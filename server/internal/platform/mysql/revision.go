package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"staragent/server/internal/document"
	"staragent/server/internal/indexing"
)

func (s *DocumentStore) UploadState(ctx context.Context, id, kb int64) (document.UploadState, error) {
	var v document.UploadState
	err := s.db.QueryRowContext(ctx, `SELECT d.id,d.document_name,d.parse_status,d.strategy_status,d.index_status,d.file_type,COALESCE(d.object_name,''),
 COALESCE(r.file_hash,''),COALESCE(r.revision_no,0),COALESCE((SELECT MAX(id) FROM nexus_agent_document_task WHERE document_id=d.id AND task_type=1 AND status=1),0)
 FROM nexus_agent_document d LEFT JOIN nexus_agent_document_revision r ON r.document_id=d.id
 WHERE d.id=? AND d.knowledge_base_id=? AND d.status=1 ORDER BY r.revision_no DESC LIMIT 1`, id, kb).
		Scan(&v.DocumentID, &v.DocumentName, &v.ParseStatus, &v.StrategyStatus, &v.IndexStatus, &v.FileType, &v.ObjectName, &v.Hash, &v.Revision, &v.TaskID)
	if errors.Is(err, sql.ErrNoRows) {
		return v, &document.UploadError{Code: 20001, Message: "该知识库中没有此文档。"}
	}
	v.Unchanged = true
	return v, err
}

// LockDocument serializes duplicate deliveries and cleanup for one document.
// The session-scoped lock is released by MySQL if the worker disconnects.
func (s *DocumentStore) LockDocument(ctx context.Context, id int64) (func(), error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("staragent:task:%d", id)
	var ok int
	if err = conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", key).Scan(&ok); err != nil || ok != 1 {
		conn.Close()
		if err == nil {
			err = errors.New("任务正在其他消费者中执行")
		}
		return nil, err
	}
	return func() {
		defer conn.Close()
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(c, "DO RELEASE_LOCK(?)", key)
	}, nil
}

func lockIdle(ctx context.Context, tx *sql.Tx, id int64) error {
	var locked int64
	if err := tx.QueryRowContext(ctx, "SELECT id FROM nexus_agent_document WHERE id=? AND status=1 FOR UPDATE", id).Scan(&locked); err != nil {
		return err
	}
	var busy int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM nexus_agent_document_task WHERE document_id=? AND task_type IN (1,2) AND task_status IN (1,2) AND status=1`, id).Scan(&busy); err != nil {
		return err
	}
	if busy > 0 {
		return document.ErrRevisionConflict
	}
	return nil
}

func (s *DocumentStore) FailQueuedParse(ctx context.Context, id, task int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE nexus_agent_document d JOIN nexus_agent_document_task t ON t.document_id=d.id
 SET t.task_status=4,t.error_msg='解析消息投递失败',t.finish_time=NOW(),d.parse_status=4,d.parse_error_msg='解析消息投递失败'
 WHERE d.id=? AND t.id=? AND t.task_status=1`, id, task)
	return err
}

func (s *DocumentStore) Inventory(ctx context.Context, id, active int64) (map[string]int, map[string]bool, error) {
	old := map[string]int{}
	cached := map[string]bool{}
	rows, err := s.db.QueryContext(ctx, `SELECT COALESCE(vector_id,''),COUNT(*) FROM nexus_agent_document_chunk
 WHERE document_id=? AND task_id=? AND status=1 GROUP BY vector_id`, id, active)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var n int
		if err = rows.Scan(&key, &n); err != nil {
			return nil, nil, err
		}
		old[key] = n
	}
	if err = rows.Err(); err != nil {
		return nil, nil, err
	}
	rows, err = s.db.QueryContext(ctx, "SELECT asset_id FROM nexus_agent_chunk_asset WHERE document_id=?", id)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			return nil, nil, err
		}
		cached[key] = true
	}
	return old, cached, rows.Err()
}

func (s *DocumentStore) Releases(ctx context.Context, id int64) ([]document.Release, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.task_id,r.revision_no,r.task_id=d.last_index_task_id,
 (SELECT COUNT(*) FROM nexus_agent_parent_split s WHERE s.document_id=d.id AND s.task_id=r.task_id),
 (SELECT COUNT(*) FROM nexus_agent_parent_split s WHERE s.document_id=d.id AND s.task_id=r.task_id AND s.reused=1),
 r.added,r.removed,r.reused,r.embedded,DATE_FORMAT(r.created_at,'%Y-%m-%d %H:%i:%s')
 FROM nexus_agent_index_release r JOIN nexus_agent_document d ON d.id=r.document_id
 WHERE d.id=? AND d.status=1 ORDER BY r.task_id DESC`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []document.Release{}
	for rows.Next() {
		var r document.Release
		if err = rows.Scan(&r.TaskID, &r.Revision, &r.Active, &r.ParentCount, &r.ParentsReused, &r.Added, &r.Removed, &r.Reused, &r.Embedded, &r.Created); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *DocumentStore) Activate(ctx context.Context, id, target, expected int64, ns string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = lockIdle(ctx, tx, id); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE nexus_agent_document d JOIN nexus_agent_index_release r ON r.document_id=d.id
 SET d.last_index_task_id=r.task_id,d.edit_time=NOW()
 WHERE d.id=? AND d.status=1 AND r.task_id=? AND d.last_index_task_id=? AND r.namespace=?`, id, target, expected, ns)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return &document.QueryError{Code: 20007, Message: "版本已变化或索引配置不匹配，请刷新。"}
	}
	return tx.Commit()
}

func (s *DocumentStore) DeleteDocument(ctx context.Context, id int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE nexus_agent_document SET status=0,last_index_task_id=NULL,edit_time=NOW() WHERE id=? AND status=1`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n > 0 {
		if err = enqueueCleanup(ctx, tx, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Resolve external candidates in ONE statement against the current publication.
// Never return raw engine payloads, which can include staged or retired versions.
func (s *DocumentStore) SearchActive(ctx context.Context, kb int64, q string, keys []string, limit int) ([]document.Hit, error) {
	hits := []document.Hit{}
	if keys != nil && len(keys) == 0 {
		return hits, nil
	}
	query := `SELECT d.id,c.task_id,c.id,c.chunk_text,COALESCE(c.section_path,''),COALESCE(c.page_range,''),COALESCE(c.vector_id,'')
 FROM nexus_agent_document d JOIN nexus_agent_document_chunk c ON c.document_id=d.id AND c.task_id=d.last_index_task_id
 WHERE d.knowledge_base_id=? AND d.status=1 AND c.status=1 `
	args := []any{kb}
	if keys == nil {
		query += " AND LOCATE(?,c.content_with_weight)>0 ORDER BY d.id,c.chunk_no LIMIT ?"
		args = append(args, q, limit)
	} else {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(keys)), ",")
		query += " AND c.vector_id IN (" + placeholders + ") ORDER BY FIELD(c.vector_id," + placeholders + "),c.chunk_no LIMIT ?"
		for range 2 {
			for _, k := range keys {
				args = append(args, k)
			}
		}
		args = append(args, limit)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var h document.Hit
		if err = rows.Scan(&h.DocumentID, &h.TaskID, &h.ChunkID, &h.Text, &h.Section, &h.Page, &h.AssetID); err != nil {
			return nil, err
		}
		hits = append(hits, h)
	}
	return hits, rows.Err()
}

func (s *DocumentStore) UpdateMetadata(ctx context.Context, id, kb, revision int64, metadata string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var locked int64
	if err = tx.QueryRowContext(ctx, "SELECT id FROM nexus_agent_document WHERE id=? AND knowledge_base_id=? AND status=1 FOR UPDATE", id, kb).Scan(&locked); err != nil {
		return err
	}
	var rev int64
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(revision_no),0) FROM nexus_agent_document_revision WHERE document_id=?", id).Scan(&rev); err != nil {
		return err
	}
	if rev != revision {
		return document.ErrRevisionConflict
	}
	if _, err = tx.ExecContext(ctx, "UPDATE nexus_agent_document SET metadata_json=?,edit_time=NOW() WHERE id=?", metadata, id); err != nil {
		return err
	}
	return tx.Commit()
}

// ParentSplits reads the active task in one pass. Unversioned parents or
// incomplete child lists are cache misses. No second copy of chunk text is stored.
func (s *DocumentStore) ParentSplits(ctx context.Context, id, task int64) (indexing.SplitCache, error) {
	if task == 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT s.split_key,s.parent_id,p.child_count,
 JSON_EXTRACT(s.seed_positions, CONCAT('$[',c.chunk_no-p.start_chunk_no,']')),c.chunk_text
 FROM nexus_agent_parent_split s
 JOIN nexus_agent_document_parent_block p ON p.id=s.parent_id AND p.document_id=s.document_id AND p.task_id=s.task_id
 JOIN nexus_agent_document_chunk c ON c.parent_block_id=p.id AND c.task_id=p.task_id AND c.document_id=p.document_id
 WHERE s.document_id=? AND s.task_id=? AND s.split_key<>'' AND p.status=1 AND c.status=1
 ORDER BY s.parent_id,c.chunk_no`, id, task)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(indexing.SplitCache)
	var last int64
	var group []indexing.Piece
	for rows.Next() {
		var key string
		var parent int64
		var count int
		var seed sql.NullInt64
		var text string
		if err = rows.Scan(&key, &parent, &count, &seed, &text); err != nil {
			return nil, err
		}
		if parent != last {
			last = parent
			group = nil
		}
		if !seed.Valid || len(out[key]) > 0 {
			continue
		}
		group = append(group, indexing.Piece{Seed: int(seed.Int64), Text: text})
		if len(group) == count {
			out[key] = group
		}
	}
	return out, rows.Err()
}
