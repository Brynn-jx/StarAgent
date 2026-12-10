// Package auth exposes the admin authentication HTTP handlers.
package auth

import (
	"net/http"

	domain "staragent/server/internal/auth"
)

// LoginRequest 是 POST /admin/auth/login 的请求体。
type LoginRequest struct {
	Username string `json:"username"` // 前端已去掉首尾空格
	Password string `json:"password"` // 前端原样发送
}

// LoginVO 是成功回包的 data，字段名必须与前端一致。
type LoginVO struct {
	Username      string `json:"username"`      // 存入 aegis-kb-admin-user
	Token         string `json:"token"`         // 存入 aegis-kb-admin-token
	ExpireMinutes int64  `json:"expireMinutes"` // 登录页不读取，与 Java 返回值保持一致
}

// Login 处理 POST /admin/auth/login：解析请求、调用校验、写统一回包。
func Login(service *domain.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
	}
}

// decodeLoginRequest 读取 JSON 中的 username 和 password。
func decodeLoginRequest(r *http.Request) (LoginRequest, error) {
	
	return LoginRequest{}, nil
}
