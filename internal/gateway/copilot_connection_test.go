package gateway

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

func TestCopilotConnectionRefusal(t *testing.T) {
	const refusal = "input item does not belong to this connection"
	for _, tc := range []struct {
		name, route, message, seal string
		retry                      bool
	}{
		{"continue", "/v1/responses", refusal, "opaque-history", true},
		{"compact", "/v1/responses/compact", refusal, "opaque-history", true},
		{"auth", "/v1/responses", "Bad credentials", "opaque-history", false},
		{"plain", "/v1/responses", refusal, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var attempts []string
			copilotFake(t, "gho_connection9850", func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/models" {
					io.WriteString(w, copilotStudentModels)
					return
				}
				if r.URL.Path != "/responses" {
					http.NotFound(w, r)
					return
				}
				b, _ := io.ReadAll(r.Body)
				mu.Lock()
				attempts = append(attempts, string(b))
				mu.Unlock()
				if !tc.retry || strings.Contains(string(b), "opaque-history") {
					w.WriteHeader(http.StatusUnauthorized)
					io.WriteString(w, `{"error":{"message":"`+tc.message+`"}}`)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if tc.route == "/v1/responses/compact" {
					io.WriteString(w, compactSealedStream("new-checkpoint"))
					return
				}
				io.WriteString(w, "event: response.completed\ndata: "+`{"type":"response.completed","response":{"id":"resp_9850","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"continued"}]}]}}`+"\n\n")
			})
			reason := ""
			if tc.seal != "" {
				reason = `{"type":"reasoning","summary":[],"encrypted_content":"` + tc.seal + `"},`
			}
			code, body := post(t, tc.route, `{"model":"copilot/gpt-5.3-codex","input":[{"role":"user","content":"first-question"},`+reason+`{"type":"function_call","name":"lookup","call_id":"call_9850","arguments":"{}"},{"type":"function_call_output","call_id":"call_9850","output":"saved-result"},{"role":"user","content":"next-question"}]}`)
			mu.Lock()
			defer mu.Unlock()
			if len(attempts) == 0 || strings.Contains(attempts[0], "opaque-history") != (tc.seal != "") {
				t.Fatalf("missing initial request: %v, %d %s", attempts, code, body)
			}
			for _, a := range attempts {
				for _, s := range []string{"first-question", "lookup", "saved-result", "next-question", "gpt-5.3-codex"} {
					if !strings.Contains(a, s) {
						t.Errorf("lost %s in %s", s, a)
					}
				}
				if strings.Count(a, "call_9850") != 2 {
					t.Errorf("call pair changed: %s", a)
				}
			}
			if !tc.retry {
				if code != 401 {
					t.Errorf("expected refusal, got %d %s", code, body)
				}
				for _, a := range attempts {
					if tc.seal != "" && !strings.Contains(a, tc.seal) {
						t.Error("stripped history on auth error")
					}
				}
				return
			}
			if code != 200 || len(attempts) != 2 || strings.Contains(attempts[1], "opaque-history") {
				t.Fatalf("got %d %s in %d attempts", code, body, len(attempts))
			}
			if tc.route == "/v1/responses/compact" {
				checkCompaction(t, body, "new-checkpoint")
			} else if !strings.Contains(body, "continued") {
				t.Errorf("missing reply: %s", body)
			}
		})
	}
}
