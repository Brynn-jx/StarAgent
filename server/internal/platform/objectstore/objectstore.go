package objectstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// Config 是 MinIO 连接和文档对象的位置。
type Config struct {
	Endpoint            string `yaml:"endpoint"`              // MinIO 地址，本地默认是 http://127.0.0.1:9000。
	AccessKey           string `yaml:"accessKey"`             // 访问账号。
	SecretKey           string `yaml:"secretKey"`             // 访问密码。
	BucketName          string `yaml:"bucket_name"`           // 文档桶；不存在时应自动创建。
	ObjectPrefix        string `yaml:"object_prefix"`         // 原始文件前缀，使用 rag/document。
	ParseTextPrefix     string `yaml:"parse_text_prefix"`     // 解析纯文本前缀，使用 rag/parsed-text。
	ParseArtifactPrefix string `yaml:"parse_artifact_prefix"` // 解析产物前缀，使用 rag/parse-artifact。
}

// StoredObject 是原始文件保存后的定位信息。
type StoredObject struct {
	BucketName string // 桶名，写入文档记录。
	ObjectName string // 对象键，解析任务凭它下载原文件。
	ObjectURL  string // 对象访问地址，写入文档记录。
}

// Client 保存和读取文档对象。
type Client struct {
	client  *minio.Client
	cfg     Config
	baseURL string // 规划化的对象存储地址，用于生成对象访问地址。

	bucketOnce sync.Once
	bucketErr  error
}

// UploadOriginal 把原始文件保存到 前缀/documentId/时间戳-文件名。
func New(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("objectstore: Endpoint 不能为空")
	}
	if strings.TrimSpace(cfg.BucketName) == "" {
		return nil, errors.New("objectstore: BucketName 不能为空")
	}

	raw := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")

	// 有协议按协议走；没写协议时默认走 TLS，避免静默降级成明文。
	secure := strings.HasPrefix(raw, "https://")
	if !secure && !strings.HasPrefix(raw, "http://") {
		secure = true
	}

	endpoint := strings.TrimPrefix(strings.TrimPrefix(raw, "https://"), "http://")
	scheme := "http"
	if secure {
		scheme = "https"
	}
	baseURL := scheme + "://" + endpoint

	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: secure,
	})
	if err != nil {
		return nil, fmt.Errorf("objectstore: 创建 MinIO 客户端失败: %w", err)
	}
	return &Client{client: client, cfg: cfg, baseURL: baseURL}, nil
}

// UploadOriginal 把原始文件保存到 <ObjectPrefix>/<documentId>/<时间戳>-<随机ID>-<文件名>。
func (c *Client) UploadOriginal(ctx context.Context, documentID int64, fileName, contentType string, body []byte) (StoredObject, error) {
	if documentID <= 0 {
		return StoredObject{}, fmt.Errorf("objectstore: documentID 非法: %d", documentID)
	}
	if err := c.ensureBucket(ctx); err != nil {
		return StoredObject{}, err
	}

	objectName, err := c.buildObjectName(documentID, fileName)
	if err != nil {
		return StoredObject{}, err
	}

	if contentType == "" {
		contentType = "application/octet-stream"
	}

	_, err = c.client.PutObject(ctx, c.cfg.BucketName, objectName, bytes.NewReader(body), int64(len(body)), minio.PutObjectOptions{
		ContentType: contentType,
	})
	if err != nil {
		return StoredObject{}, fmt.Errorf("objectstore: 上传对象 %q 失败: %w", objectName, err)
	}

	return StoredObject{
		BucketName: c.cfg.BucketName,
		ObjectName: objectName,
		ObjectURL:  c.publicURL(objectName),
	}, nil
}

// ensureBucket 只在首次上传时检查并创建 bucket，并发下由 sync.Once 串行化。
func (c *Client) ensureBucket(ctx context.Context) error {
	c.bucketOnce.Do(func() {
		exists, err := c.client.BucketExists(ctx, c.cfg.BucketName)
		if err != nil {
			c.bucketErr = fmt.Errorf("objectstore: 检查 bucket %q 失败: %w", c.cfg.BucketName, err)
			return
		}
		if exists {
			return
		}
		err = c.client.MakeBucket(ctx, c.cfg.BucketName, minio.MakeBucketOptions{})
		if err != nil {
			resp := minio.ToErrorResponse(err)
			if resp.Code == "BucketAlreadyOwnedByYou" || resp.Code == "BucketAlreadyExists" {
				return // 并发下别人先建好了，视为成功
			}
			c.bucketErr = fmt.Errorf("objectstore: 创建 bucket %q 失败: %w", c.cfg.BucketName, err)
		}
	})
	return c.bucketErr
}

// buildObjectName 生成对象键：<prefix>/<documentID>/<毫秒时间戳>-<随机ID>-<安全文件名>。
func (c *Client) buildObjectName(documentID int64, fileName string) (string, error) {
	name := strings.TrimSpace(fileName)
	if name == "" {
		name = "document.bin"
	}

	// 统一分隔符后只取最后一段，彻底杜绝路径注入。
	name = strings.ReplaceAll(name, "\\", "/")
	if i := strings.LastIndex(name, "/"); i >= 0 {
		name = name[i+1:]
	}
	name = strings.NewReplacer("\x00", "", "#", "-", "?", "-").Replace(name)
	if name == "" || name == "." || name == ".." {
		name = "document.bin"
	}

	id, err := randomHex(8)
	if err != nil {
		return "", fmt.Errorf("objectstore: 生成对象 ID 失败: %w", err)
	}

	base := fmt.Sprintf("%d/%d-%s-%s", documentID, time.Now().UnixMilli(), id, name)
	prefix := strings.Trim(c.cfg.ObjectPrefix, "/")
	if prefix == "" {
		return base, nil
	}
	return prefix + "/" + base, nil
}

// publicURL 逐段转义对象键，保留 / 作为分隔符，避免中文、空格、#、? 破坏地址。
func (c *Client) publicURL(objectName string) string {
	segs := strings.Split(objectName, "/")
	for i := range segs {
		segs[i] = url.PathEscape(segs[i])
	}
	return c.baseURL + "/" + url.PathEscape(c.cfg.BucketName) + "/" + strings.Join(segs, "/")
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// DownloadOriginal 按对象键下载原始文件的全部字节。
func (c *Client) DownloadOriginal(ctx context.Context, objectName string) ([]byte, error) {
	// objectName 为空时返回错误。
	// 用 c.cfg.BucketName 和 objectName 调用 c.client.GetObject，读完后关闭。
	obj, err := c.client.GetObject(ctx, c.cfg.BucketName, objectName, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer obj.Close()
	body, err := io.ReadAll(obj)
	if err != nil {
		return nil, err
	}
	return body, nil
}

// RemoveOriginal 删除原始文件。
func (c *Client) RemoveOriginal(ctx context.Context, stored StoredObject) error {
	if strings.TrimSpace(stored.BucketName) == "" || strings.TrimSpace(stored.ObjectName) == "" {
		return fmt.Errorf("objectstore: 缺少要删除的对象位置")
	}
	err := c.client.RemoveObject(ctx, stored.BucketName, stored.ObjectName, minio.RemoveObjectOptions{})
	if err != nil {
		return fmt.Errorf("objectstore: 删除对象 %q 失败: %w", stored.ObjectName, err)
	}
	return nil
}

// UploadParsedText 把解析纯文本保存到 <ParseTextPrefix>/<parseTaskID>.txt。
func (c *Client) UploadParsedText(ctx context.Context, parseTaskID int64, text string) (string, error) {
	if parseTaskID <= 0 {
		return "", fmt.Errorf("objectstore: parseTaskID 非法: %d", parseTaskID)
	}
	if err := c.ensureBucket(ctx); err != nil {
		return "", err
	}
	prefix := strings.Trim(c.cfg.ParseTextPrefix, "/")
	if prefix == "" {
		prefix = "rag/parsed-text"
	}
	objectName := prefix + "/" + strconv.FormatInt(parseTaskID, 10) + ".txt"
	body := []byte(text)
	_, err := c.client.PutObject(ctx, c.cfg.BucketName, objectName, bytes.NewReader(body), int64(len(body)), minio.PutObjectOptions{
		ContentType: "text/plain; charset=utf-8",
	})
	if err != nil {
		return "", fmt.Errorf("objectstore: 上传解析文本 %q 失败: %w", objectName, err)
	}
	return objectName, nil
}
