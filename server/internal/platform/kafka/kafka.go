package kafka

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

type Config struct {
	Brokers      []string `yaml:"brokers"`
	Topic        string   `yaml:"topic"`
	GroupID      string   `yaml:"groupId"`
	IndexTopic   string   `yaml:"indexTopic"`
	IndexGroupID string   `yaml:"indexGroupId"`
	Username     string   `yaml:"username"`
	Password     string   `yaml:"password"`
}

type ParseRouteMessage struct {
	DocumentID int64 `json:"documentId"`
	TaskID     int64 `json:"taskId"`
}

// IndexBuildMessage 是索引构建主题里的消息。切块发生在消费者里，消息只带三个 ID。
type IndexBuildMessage struct {
	DocumentID int64 `json:"documentId"`
	TaskID     int64 `json:"taskId"`
	PlanID     int64 `json:"planId"`
}

const (
	defaultIndexTopic   = "nexus-agent-pro-document-index-build"
	defaultIndexGroupID = "nexus-agent-pro-document-manage-index"
)

// IndexConfig 返回索引构建生产者和消费者使用的配置。
func (c Config) IndexConfig() Config {
	out := c
	out.Topic = strings.TrimSpace(c.IndexTopic)
	if out.Topic == "" {
		out.Topic = defaultIndexTopic
	}
	out.GroupID = strings.TrimSpace(c.IndexGroupID)
	if out.GroupID == "" {
		out.GroupID = defaultIndexGroupID
	}
	return out
}

type Publisher struct {
	writer    *kafka.Writer
	transport *kafka.Transport
	closeOnce sync.Once
	closeErr  error
}

func New(cfg Config) (*Publisher, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: brokers 不能为空")
	}
	if strings.TrimSpace(cfg.Topic) == "" {
		return nil, errors.New("kafka: topic 不能为空")
	}

	var transport *kafka.Transport
	if strings.TrimSpace(cfg.Username) != "" {
		if strings.TrimSpace(cfg.Password) == "" {
			return nil, errors.New("kafka: password 为空")
		}
		transport = &kafka.Transport{
			SASL: plain.Mechanism{
				Username: cfg.Username,
				Password: cfg.Password,
			},
			TLS: &tls.Config{MinVersion: tls.VersionTLS12},
		}
	}
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Brokers...),
		Topic:                  cfg.Topic,
		Balancer:               &kafka.Murmur2Balancer{},
		RequiredAcks:           kafka.RequireAll,
		Async:                  false,
		BatchSize:              100,
		BatchTimeout:           10 * time.Millisecond,
		WriteBackoffMin:        100 * time.Millisecond,
		WriteBackoffMax:        time.Second,
		Compression:            kafka.Snappy,
		AllowAutoTopicCreation: true,
	}
	if transport != nil {
		writer.Transport = transport
	}
	return &Publisher{transport: transport, writer: writer}, nil
}

func (p *Publisher) SendParseRoute(ctx context.Context, message ParseRouteMessage) error {
	if message.DocumentID <= 0 || message.TaskID <= 0 {
		return fmt.Errorf("kafka: 文档或任务 ID 非法 docID=%d taskID=%d", message.DocumentID, message.TaskID)
	}
	body, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("kafka: 编码解析路由失败 docID=%d taskID=%d: %w", message.DocumentID, message.TaskID, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(strconv.FormatInt(message.DocumentID, 10)),
		Value: body,
	}); err != nil {
		return fmt.Errorf("kafka: 发送解析路由失败 docID=%d taskID=%d: %w", message.DocumentID, message.TaskID, err)
	}
	return nil
}

// SendIndexBuild 在构建任务提交后投递索引消息。
func (p *Publisher) SendIndexBuild(ctx context.Context, message IndexBuildMessage) error {
	if message.DocumentID <= 0 || message.TaskID <= 0 || message.PlanID <= 0 {
		return fmt.Errorf("kafka: 索引构建 ID 非法 docID=%d taskID=%d planID=%d", message.DocumentID, message.TaskID, message.PlanID)
	}
	body, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("kafka: 编码索引构建失败 docID=%d taskID=%d: %w", message.DocumentID, message.TaskID, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(strconv.FormatInt(message.DocumentID, 10)),
		Value: body,
	}); err != nil {
		return fmt.Errorf("kafka: 发送索引构建失败 docID=%d taskID=%d: %w", message.DocumentID, message.TaskID, err)
	}
	return nil
}

func (p *Publisher) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		p.closeErr = p.writer.Close()
		if p.transport != nil {
			p.transport.CloseIdleConnections()
		}
	})
	return p.closeErr
}
