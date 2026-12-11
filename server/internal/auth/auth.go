// Package auth holds admin login and token checks.
package auth
import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"
	"os"
	"gopkg.in/yaml.v3"
)

// Config 对应系统配置中的 adminAuth 四项。
type Config struct {
	Username           string `yaml:"username"`           // 登录用户名，缺省 admin
	Password           string `yaml:"password"`           // 登录密码，明文整段比较
	TokenSecret        string `yaml:"tokenSecret"`        // JWT 签名密钥，至少 32 字节
	TokenExpireMinutes int64  `yaml:"tokenExpireMinutes"` // Token 有效期，单位分钟，缺省 720
}

// LoginResult 是登录成功后的业务结果。
type LoginResult struct {
	Username      string
	Token         string
	ExpireMinutes int64
}

// LoginError 表示账号或密码错误。HTTP 仍返回 200，回包 code 为 401。
type LoginError struct {
	Code    int
	Message string
}

func (e *LoginError) Error() string {
	return e.Message
}

// Service 执行登录校验和 Token 签发。
type Service struct {
	cfg Config
}

// New 用登录配置创建服务。
func New(cfg Config) *Service {
	return &Service{cfg: cfg}
}

type fileConfig struct {
	AdminAuth Config `yaml:"adminAuth"`
}

// LoadConfig 从 config.yaml 读取 adminAuth。
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg fileConfig
	err = yaml.Unmarshal(data, &cfg) // 先按照键值对解析为fileConfig结构体，再按照标签映射到结构体字段，有两步映射
	if err != nil {
		return Config{}, err
	}
	return cfg.AdminAuth, nil
}

// Login 去掉首尾空格后比较账号密码，通过后签发 Token。
func (s *Service) Login(username, password string) (LoginResult, error) {
	username = strings.TrimSpace(username)
	password = strings.TrimSpace(password)
	if username != s.cfg.Username || password != s.cfg.Password {
		return LoginResult{}, &LoginError{Code: 401, Message: "账号或密码错误"}
	}
	token, err := s.signToken(username)
	if err != nil {
		return LoginResult{}, err
	}
	return LoginResult{Username: username, Token: token, ExpireMinutes: s.cfg.TokenExpireMinutes}, nil
}

// signToken 用 HMAC-SHA256 签发 JWT，载荷包含 sub、iat、exp。
func (s *Service) signToken(username string) (string, error) {
	now := time.Now()
	headerJSON, err := json.Marshal(struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}{Alg: "HS256", Typ: "JWT"})
	if err != nil {
		return "", err
	}

	payloadJSON, err := json.Marshal(struct {
		Sub string `json:"sub"`
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
	}{
		Sub: username,
		Iat: now.Unix(),
		Exp: now.Add(time.Duration(s.cfg.TokenExpireMinutes) * time.Minute).Unix(),
	})
	if err != nil {
		return "", err
	}

	unsigned := base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(payloadJSON)
	mac := hmac.New(sha256.New, []byte(s.cfg.TokenSecret))
	mac.Write([]byte(unsigned))
	signature := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return unsigned + "." + signature, nil
}

