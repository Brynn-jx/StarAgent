// Package httpapi contains the HTTP envelope and request middleware.
package httpapi

// Response is the JSON envelope expected by the existing Vue client.
type Response struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}
