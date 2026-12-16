// Package ragtools 调用 Python 解析服务。
package ragtools

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"bytes"
	"io"
	"fmt"
)

// Config 是 Python rag-tools 的地址。
type Config struct {
	BaseURL string `yaml:"base_url"`
}

// ParseRequest 是 POST /document/parse 的请求体。
type ParseRequest struct {
	FileName      string `json:"fileName"`
	MimeType      string `json:"mimeType"`
	FileType      string `json:"fileType"`
	ContentBase64 string `json:"contentBase64"`
}

// ParseArtifact 是解析器返回的一份产物。内容仍是 Base64。
type ParseArtifact struct {
	ArtifactType  string `json:"artifactType"`
	FileName      string `json:"fileName"`
	ContentType   string `json:"contentType"`
	ContentBase64 string `json:"contentBase64"`
	ContentHash   string `json:"contentHash"`
	ParserName    string `json:"parserName"`
	ParserVersion string `json:"parserVersion"`
}

// ParseBlock 是解析器返回的一个内容块。
type ParseBlock struct {
	BlockNo            int        `json:"blockNo"`
	BlockType          string     `json:"blockType"`
	ParentBlockNo      *int       `json:"parentBlockNo"`
	SectionPath        string     `json:"sectionPath"`
	CanonicalPath      string     `json:"canonicalPath"`
	PageNo             *int       `json:"pageNo"`
	PageRange          string     `json:"pageRange"`
	BboxJSON           string     `json:"bboxJson"`
	Text               string     `json:"text"`
	ContentWithWeight  string     `json:"contentWithWeight"`
	TableHTML          string     `json:"tableHtml"`
	TableRows          [][]string `json:"tableRows"`
	ImageFileName      string     `json:"imageFileName"`
	ImageContentBase64 string     `json:"imageContentBase64"`
	ImageCaption       string     `json:"imageCaption"`
	MetadataJSON       string     `json:"metadataJson"`
}

// ParseResult 是 POST /document/parse 的响应体。
type ParseResult struct {
	ParsedText          string          `json:"parsedText"`
	CharCount           int             `json:"charCount"`
	TokenCount          int             `json:"tokenCount"`
	StructureLevel      int             `json:"structureLevel"`
	ContentQualityLevel int             `json:"contentQualityLevel"`
	HeadingCount        int             `json:"headingCount"`
	ParagraphCount      int             `json:"paragraphCount"`
	MaxParagraphLength  int             `json:"maxParagraphLength"`
	Artifacts           []ParseArtifact `json:"artifacts"`
	Blocks              []ParseBlock    `json:"blocks"`
	ProviderName        string          `json:"providerName"`
	ProviderVersion     string          `json:"providerVersion"`
	Capabilities        []string        `json:"capabilities"`
	ElapsedMs           int             `json:"elapsedMs"`
	Warnings            []string        `json:"warnings"`
	FailedReason        string          `json:"failedReason"`
	TraceMetadata       map[string]any  `json:"traceMetadata"`
	MarkdownSyntax      json.RawMessage `json:"markdownSyntax"`
}

// Client 访问 Python rag-tools。
type Client struct {
	baseURL string
	http    *http.Client
}

// New 检查地址并设置 10 分钟读取超时。它不发起网络请求。
func New(cfg Config) (*Client, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		return nil, errors.New("ragtools: base_url 不能为空")
	}
	return &Client{
		baseURL: baseURL,
		http:    &http.Client{Timeout: 10 * time.Minute},
	}, nil
}

// Parse 把一份原始文件交给 Python，并返回解析结果。
func (c *Client) Parse(ctx context.Context, request ParseRequest) (ParseResult, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return ParseResult{}, fmt.Errorf("ragtools: 编码解析请求失败: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/document/parse", bytes.NewReader(body))
	if err != nil {
		return ParseResult{}, fmt.Errorf("ragtools: 创建解析请求失败: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return ParseResult{}, fmt.Errorf("ragtools: 调用解析服务失败: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return ParseResult{}, fmt.Errorf("ragtools: 读取解析响应失败: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ParseResult{}, fmt.Errorf("ragtools: 解析服务返回 %d: %s", resp.StatusCode, respBody)
	}

	var result ParseResult
	if err := json.Unmarshal(respBody, &result); err != nil {
		return ParseResult{}, fmt.Errorf("ragtools: 解析响应 JSON 失败: %w", err)
	}
	if strings.TrimSpace(result.ParsedText) == "" {
		return ParseResult{}, errors.New("ragtools: 解析结果 parsedText 为空")
	}
	return result, nil
}