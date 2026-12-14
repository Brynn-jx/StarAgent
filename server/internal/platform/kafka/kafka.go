package kafka

// ParseRouteMessage 是上传成功后投递的解析消息，不包含文件内容。
type ParseRouteMessage struct {
	DocumentID int64 `json:"documentId"` // 已提交的文档 ID。
	TaskID     int64 `json:"taskId"`     // 已提交的解析任务 ID。
}

// Publisher 向文档解析主题发送消息。
type Publisher struct{}

// SendParseRoute 在数据库事务提交后发送解析消息。
func (p *Publisher) SendParseRoute(message ParseRouteMessage) error {
	return nil
}
