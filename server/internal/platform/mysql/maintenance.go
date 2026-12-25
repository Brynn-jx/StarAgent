package mysql

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"staragent/server/internal/document"
	"staragent/server/internal/platform/kafka"
	"time"
)

// The queue is updated in the same transaction as a new build or a tombstone.
// A second update during remote cleanup must not be acknowledged by an older run.
func enqueueCleanup(ctx context.Context, tx *sql.Tx, id int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO nexus_agent_index_cleanup(document_id,generation)
 VALUES(?,1) ON DUPLICATE KEY UPDATE generation=generation+1,updated_at=NOW()`, id)
	return err
}

func (s *DocumentStore) Maintain(ctx context.Context, svc *document.Service) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if err := s.requeue(ctx, svc); err != nil {
			log.Printf("重新投递失败: %v", err)
		}
		if err := s.CleanIndexes(ctx, svc.Engine.Targets); err != nil {
			log.Printf("清理索引失败: %v", err)
		}
	}
}

// Recover the commit-to-Kafka gap. Replayed messages acquire the same document
// lock and re-read terminal status before doing work.
func (s *DocumentStore) requeue(ctx context.Context, svc *document.Service) error {
	rows, err := s.db.QueryContext(ctx, `SELECT t.document_id,t.id,t.task_type,COALESCE(t.plan_id,0)
 FROM nexus_agent_document_task t JOIN nexus_agent_document d ON d.id=t.document_id
 WHERE d.status=1 AND t.status=1 AND t.task_status IN (1,2) AND t.edit_time<NOW()-INTERVAL 5 MINUTE
 AND t.task_type IN (1,2) AND IS_FREE_LOCK(CONCAT('staragent:task:',d.id))=1
 ORDER BY t.edit_time LIMIT 50`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var doc, task, kind, plan int64
		if err = rows.Scan(&doc, &task, &kind, &plan); err != nil {
			return err
		}
		if kind == 1 {
			err = svc.Queue.SendParseRoute(ctx, kafka.ParseRouteMessage{DocumentID: doc, TaskID: task})
		} else {
			err = svc.IndexQueue.SendIndexBuild(ctx, kafka.IndexBuildMessage{DocumentID: doc, TaskID: task, PlanID: plan})
		}
		if err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *DocumentStore) CleanIndexes(ctx context.Context, targets []document.Projection) error {
	rows, err := s.db.QueryContext(ctx, `SELECT document_id FROM nexus_agent_index_cleanup ORDER BY updated_at LIMIT 100`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	var failures error
	for _, id := range ids {
		if err = s.cleanDocument(ctx, id, targets); err != nil {
			failures = errors.Join(failures, err)
			_, _ = s.db.ExecContext(ctx, "UPDATE nexus_agent_index_cleanup SET updated_at=NOW() WHERE document_id=?", id)
		}
	}
	return failures
}

func (s *DocumentStore) cleanDocument(ctx context.Context, id int64, targets []document.Projection) error {
	unlock, err := s.LockDocument(ctx, id)
	if err != nil {
		return err
	}
	defer unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var active, generation int64
	var live bool
	err = tx.QueryRowContext(ctx, `SELECT d.status,COALESCE(d.last_index_task_id,0),q.generation FROM nexus_agent_document d
 JOIN nexus_agent_index_cleanup q ON q.document_id=d.id WHERE d.id=? FOR UPDATE`, id).Scan(&live, &active, &generation)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	if live {
		var busy int
		if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM nexus_agent_document_task WHERE document_id=? AND status=1 AND task_type=2 AND task_status IN (1,2)", id).Scan(&busy); err != nil {
			return err
		}
		if busy > 0 {
			return nil
		}
	}
	// Keep the five most recent releases plus the current one if rolled back further.
	rows, err := tx.QueryContext(ctx, "SELECT task_id FROM nexus_agent_index_release WHERE document_id=? ORDER BY task_id DESC", id)
	if err != nil {
		return err
	}
	defer rows.Close()
	var retired []int64
	i := 0
	for rows.Next() {
		var task int64
		if err = rows.Scan(&task); err != nil {
			return err
		}
		if !live || (i >= 5 && task != active) {
			retired = append(retired, task)
		}
		i++
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, task := range retired {
		for _, table := range []string{"nexus_agent_parent_split", "nexus_agent_document_chunk", "nexus_agent_document_parent_block", "nexus_agent_index_release"} {
			if _, err = tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE document_id=? AND task_id=?", id, task); err != nil {
				return err
			}
		}
	}
	if _, err = tx.ExecContext(ctx, `DELETE a FROM nexus_agent_chunk_asset a LEFT JOIN
 (SELECT DISTINCT vector_id FROM nexus_agent_document_chunk WHERE document_id=? AND status=1) c
 ON c.vector_id=a.asset_id WHERE a.document_id=? AND c.vector_id IS NULL`, id, id); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if len(targets) > 0 {
		_, assets, err := s.Inventory(ctx, id, active)
		if err != nil {
			return err
		}
		keys := make([]string, 0, len(assets))
		for key := range assets {
			keys = append(keys, key)
		}
		for _, target := range targets {
			if err = target.Prune(ctx, id, keys); err != nil {
				return err
			}
		}
	}
	_, err = s.db.ExecContext(ctx, "DELETE FROM nexus_agent_index_cleanup WHERE document_id=? AND generation=?", id, generation)
	return err
}
