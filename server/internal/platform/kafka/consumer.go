package kafka

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

// Consumer 读取解析路由主题，把每条消息交给处理函数。
type Consumer struct {
	brokers  []string
	topic    string
	groupID  string
	username string
	password string
}

// NewConsumer 检查消费者必需的配置。它不连接 Kafka。
func NewConsumer(cfg Config) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: brokers 不能为空")
	}
	if strings.TrimSpace(cfg.Topic) == "" {
		return nil, errors.New("kafka: topic 不能为空")
	}
	if strings.TrimSpace(cfg.GroupID) == "" {
		return nil, errors.New("kafka: groupId 不能为空")
	}
	return &Consumer{
		brokers:  cfg.Brokers,
		topic:    cfg.Topic,
		groupID:  cfg.GroupID,
		username: cfg.Username,
		password: cfg.Password,
	}, nil
}

// Run 持续读取解析消息。ctx 取消时退出。
func (c *Consumer) Run(ctx context.Context, handle func(context.Context, ParseRouteMessage) error) error {
	// 用 kafka.NewReader 创建 Reader。
	// Brokers、Topic、GroupID 用 c 上的字段。
	// StartOffset 用 kafka.FirstOffset，消费组还没有提交位点时，从主题里已有的消息开始读。
	// 配置了用户名时，再给 Reader 配带 SASL 的 Dialer。
	// 循环调用 FetchMessage。JSON 解成 ParseRouteMessage 后调用 handle。
	// handle 返回 nil 后再 CommitMessages。返回错误时先不要提交，退出循环。
	// 函数退出前 Close Reader。
	if handle == nil {
		return errors.New("kafka: handle 不能为空")
	}
	var dialer *kafka.Dialer
	if strings.TrimSpace(c.username) != "" {
		dialer = &kafka.Dialer{
			Timeout: 10 * time.Second,
			SASLMechanism: plain.Mechanism{
				Username: c.username,
				Password: c.password,
			},
			TLS: &tls.Config{MinVersion: tls.VersionTLS12},
		}
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     c.brokers,
		Topic:       c.topic,
		GroupID:     c.groupID,
		StartOffset: kafka.FirstOffset,
		Dialer:      dialer,
	})
	defer reader.Close()
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		var message ParseRouteMessage
		if err := json.Unmarshal(msg.Value, &message); err != nil {
			if err := reader.CommitMessages(ctx, msg); err != nil {
				return err
			}
			continue
		}
		if err := retryDelivery(ctx, message, handle); err != nil {
			return err
		}
		if err := reader.CommitMessages(ctx, msg); err != nil {
			return err
		}
	}
}

// RunIndex 持续读取索引构建消息。ctx 取消时退出。
func (c *Consumer) RunIndex(ctx context.Context, handle func(context.Context, IndexBuildMessage) error) error {
	if handle == nil {
		return errors.New("kafka: handle 不能为空")
	}
	var dialer *kafka.Dialer
	if strings.TrimSpace(c.username) != "" {
		dialer = &kafka.Dialer{
			Timeout: 10 * time.Second,
			SASLMechanism: plain.Mechanism{
				Username: c.username,
				Password: c.password,
			},
			TLS: &tls.Config{MinVersion: tls.VersionTLS12},
		}
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     c.brokers,
		Topic:       c.topic,
		GroupID:     c.groupID,
		StartOffset: kafka.FirstOffset,
		Dialer:      dialer,
	})
	defer reader.Close()
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		var message IndexBuildMessage
		if err := json.Unmarshal(msg.Value, &message); err != nil {
			if err := reader.CommitMessages(ctx, msg); err != nil {
				return err
			}
			continue
		}
		if err := retryDelivery(ctx, message, handle); err != nil {
			return err
		}
		if err := reader.CommitMessages(ctx, msg); err != nil {
			return err
		}
	}
}

func retryDelivery[T any](ctx context.Context, message T, handle func(context.Context, T) error) error {
	for {
		if err := handle(ctx, message); err == nil {
			return nil
		} else {
			log.Printf("任务执行中断，将重试: %v", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
}
