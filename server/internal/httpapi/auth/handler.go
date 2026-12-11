// Package auth exposes the admin authentication HTTP handlers.
package auth

import (
	"net/http"
	"encoding/json"
	"errors"
	domain "staragent/server/internal/auth"
	httpapi "staragent/server/internal/httpapi"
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
		req, err := decodeLoginRequest(r)
		if err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		token, err := service.Login(req.Username, req.Password)
		if err != nil {
			var loginErr *domain.LoginError
			if errors.As(err, &loginErr) {
				httpapi.Write(w, httpapi.Fail(loginErr.Code, loginErr.Message))
				return
			}
			httpapi.Write(w, httpapi.SystemError())
			return
		}
	
		httpapi.Write(w, httpapi.OKData(LoginVO{
			Username:      req.Username,
			Token:         token.Token,
			ExpireMinutes: token.ExpireMinutes,
		}))
	}
}

// decodeLoginRequest 读取 JSON 中的 username 和 password。
func decodeLoginRequest(r *http.Request) (LoginRequest, error) {
	var req LoginRequest
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		return LoginRequest{}, err
	}
	return req, nil
}
