// Package httpapi contains the HTTP envelope and request middleware.
package httpapi

import (
	"encoding/json"
	"net/http"
)

// Response is the JSON envelope expected by the existing Vue client.
type Response struct {
	Code    int `json:"code"`
	Message *string `json:"message"`
	Data    any    `json:"data"`
}


const systemErrorMessage = "系统异常，请稍后重试"

func OK() Response {
	return Response{
		Code: 0,
		Message: "成功",
		Data: nil,
	}
}

// OKData 对应 ApiResponse.ok(data)，message 保持 null。
func OKData(data any) Response {
	return Response{Code: 0, Data: data}
}

// Fail 对应 ApiResponse.error(code, message)，data 保持 null。
func Fail(code int, message string) Response {
	return Response{Code: code, Message: &message}
}

// SystemError 对应无参 ApiResponse.error()。
func SystemError() Response {
	message := systemErrorMessage
	return Response{Code: -100, Message: &message}
}

//
func Write(w http.ResponseWriter, body Response) {
	write(w, http.StatusOK, body)
}

func WriteStatus(w http.ResponseWriter, status int, body Response) {
	write(w, status, body)
}

// 设置返回的头和状态码，然后将内容变成json并写入响应体
func write(w http.ResponseWriter, status int , body Response) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	encoder.Encode(body)
}