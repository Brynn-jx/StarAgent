// Package modelclient 调用切块和其他文本模型。
package modelclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"staragent/server/internal/indexing"
)

// Config 是 OpenAI 兼容聊天接口的配置。
type Config struct {
	BaseURL      string `yaml:"base_url"`
	APIKey       string `yaml:"api_key"`
	ChatModel    string `yaml:"chat_model"`
	SplitVersion string `yaml:"split_version"`
}

// Client 调用兼容 /v1/chat/completions 的模型服务。
type Client struct {
	baseURL      string
	apiKey       string
	chatModel    string
	splitVersion string
	http         *http.Client
}

// New 检查配置。地址、密钥或模型名为空时，返回不可用客户端。
func New(cfg Config) *Client {
	return &Client{
		baseURL:      strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		apiKey:       strings.TrimSpace(cfg.APIKey),
		chatModel:    strings.TrimSpace(cfg.ChatModel),
		splitVersion: cfg.SplitVersion,
		http:         &http.Client{Timeout: 2 * time.Minute},
	}
}

// Available 表示推荐和切块都可以使用大模型。
func (c *Client) Available() bool {
	return c != nil && c.baseURL != "" && c.apiKey != "" && c.chatModel != ""
}

// SplitNamespace excludes credentials. Bump split_version when a model alias changes.
func (c *Client) SplitNamespace() string {
	if !c.Available() {
		return ""
	}
	payload, _ := json.Marshal([]any{c.chatURL(), c.chatPayload(""), c.splitVersion})
	return string(payload)
}

// Split 按父块或子块提示词调用模型，并解析返回的 JSON 数组。
func (c *Client) Split(ctx context.Context, req indexing.SplitRequest) ([]string, error) {
	if !c.Available() {
		return nil, errors.New("modelclient: 切块模型不可用")
	}
	payload, err := json.Marshal(c.chatPayload(indexing.LLMPrompt(req)))
	if err != nil {
		return nil, fmt.Errorf("modelclient: 编码切块请求失败: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.chatURL(), bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("modelclient: 创建切块请求失败: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("modelclient: 调用切块模型失败: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("modelclient: 读取切块响应失败: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("modelclient: 切块模型返回 %d: %s", resp.StatusCode, body)
	}

	var result chatResponse
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("modelclient: 解析切块响应失败: %w", err)
	}
	if len(result.Choices) == 0 {
		return nil, errors.New("modelclient: 切块模型没有返回内容")
	}
	return parseChunkArray(result.Choices[0].Message.Content)
}

func (c *Client) chatPayload(prompt string) map[string]any {
	payload := map[string]any{
		"model": c.chatModel,
		"messages": []map[string]string{
			{"role": "user", "content": prompt},
		},
		"temperature": 0,
	}
	if strings.Contains(strings.ToLower(c.baseURL), "deepseek") {
		payload["thinking"] = map[string]string{"type": "disabled"}
	}
	return payload
}

func (c *Client) chatURL() string {
	if strings.HasSuffix(c.baseURL, "/chat/completions") {
		return c.baseURL
	}
	if strings.HasSuffix(c.baseURL, "/v1") {
		return c.baseURL + "/chat/completions"
	}
	return c.baseURL + "/v1/chat/completions"
}

type chatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

func parseChunkArray(content string) ([]string, error) {
	content = strings.TrimSpace(content)
	start := strings.Index(content, "[")
	end := strings.LastIndex(content, "]")
	if start < 0 || end <= start {
		return nil, errors.New("modelclient: 切块模型没有返回 JSON 数组")
	}
	var parts []string
	if err := json.Unmarshal([]byte(content[start:end+1]), &parts); err != nil {
		return nil, fmt.Errorf("modelclient: 解析切块数组失败: %w", err)
	}
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result, nil
}
