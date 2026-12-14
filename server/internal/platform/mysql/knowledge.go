package mysql

import(
	"database/sql"
	"staragent/server/internal/knowledge"
)

type KnowledgeStore struct {
	db *sql.DB
}

func NewKnowledgeStore(db *sql.DB) *KnowledgeStore {
	return &KnowledgeStore{db: db}
}

func (s *KnowledgeStore) FindEnabledKnowledge(id int64) (knowledge.Base, error) {
	var base knowledge.Base
	err := s.db.QueryRow(`
		SELECT id, base_name
		FROM nexus_agent_knowledge_base
		WHERE id = ? AND status = 1
		LIMIT 1`, id).Scan(&base.ID, &base.Name)
	return base, err
}

func (s *KnowledgeStore) ListEnabled() ([]knowledge.Base, error) {
	rows, err := s.db.Query(`
		SELECT id, base_name
		FROM nexus_agent_knowledge_base
		WHERE status = 1
		ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	bases := make([]knowledge.Base, 0)
	for rows.Next() {
		var base knowledge.Base
		if err := rows.Scan(&base.ID, &base.Name); err != nil {
			return nil, err
		}
		bases = append(bases, base)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return bases, nil
}



