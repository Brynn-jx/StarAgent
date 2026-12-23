package modelclient

import "testing"

func TestChatPayloadDisablesDeepSeekThinking(t *testing.T) {
	client := New(Config{
		BaseURL:   "https://api.deepseek.com",
		APIKey:    "test-key",
		ChatModel: "deepseek-flash",
	})
	payload := client.chatPayload("切块")
	thinking, ok := payload["thinking"].(map[string]string)
	if !ok || thinking["type"] != "disabled" {
		t.Fatalf("thinking = %#v, want disabled", payload["thinking"])
	}
	if payload["temperature"] != 0 {
		t.Fatalf("temperature = %#v, want 0", payload["temperature"])
	}
}

func TestChatPayloadOmitsThinkingForOtherProviders(t *testing.T) {
	client := New(Config{
		BaseURL:   "https://api.openai.com/v1",
		APIKey:    "test-key",
		ChatModel: "gpt-test",
	})
	payload := client.chatPayload("切块")
	if _, ok := payload["thinking"]; ok {
		t.Fatalf("thinking = %#v, want omitted", payload["thinking"])
	}
}
