package knowledge

import (
	"database/sql"
	"errors"
)

// Base 是上传时需要确认的知识库。
type Base struct {
	ID   int64  // 知识库 ID。
	Name string // 写入文档记录的知识库名称。
}

// Error 是可直接展示给前端的知识库错误。
type Error struct {
	Code    int
	Message string
}

func (e *Error) Error() string {
	return e.Message
}

// Store 是知识库存储接口。
type Store interface {
	FindEnabledKnowledge(id int64) (Base, error)
	ListEnabled() ([]Base, error)
}

// Catalog 查询可用于上传的知识库。
type Catalog struct{
	store Store
}

// NewCatalog 创建一个新的 Catalog。
func NewCatalog(store Store) *Catalog {
	return &Catalog{store: store}
}

// RequireEnabled 确认知识库存在且可用，否则上传不能继续。
func (c *Catalog) RequireEnabled(id int64) (Base, error) {
	if id <= 0 {
		return Base{}, &Error{Code: 10054, Message: "knowledgeBaseId 不能为空。"}
	}

	base, err := c.store.FindEnabledKnowledge(id)
	if errors.Is(err, sql.ErrNoRows) {
		return Base{}, &Error{Code: 10054, Message: "知识库不存在或已停用。"}
	}
	if err != nil {
		return Base{}, err
	}
	return base, nil
}

func (c *Catalog) ListEnabled() ([]Base, error) {
	return c.store.ListEnabled()
}
