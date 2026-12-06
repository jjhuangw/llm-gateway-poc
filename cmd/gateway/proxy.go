package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	c "llmgw-poc/internal/common"
)

var netDialer = net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}

type fwdResult struct {
	committed bool // something was written to the client: no more retries possible
	status    int
	tokens    int64
	ttftMs    int64
	err       error
}

func (g *GW) commitHeaders(w http.ResponseWriter, p c.Pool, reason string, stream bool, status int) {
	h := w.Header()
	h.Set("X-Llmgw-Gateway", g.name)
	h.Set("X-Llmgw-Pool", p.Name)
	h.Set("X-Llmgw-Decision", reason)
	if stream {
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
	} else {
		h.Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
}

func (g *GW) forward(w http.ResponseWriter, body []byte, model string, p c.Pool, stream bool, reason string, start time.Time) fwdResult {
	g.router.inflight[p.Name].Add(1)
	defer g.router.inflight[p.Name].Add(-1)
	if p.Engine == "gemini" {
		return g.forwardGemini(w, body, model, p, stream, reason, start)
	}
	var m map[string]any
	_ = json.Unmarshal(body, &m)
	m["model"] = model
	if stream {
		m["stream_options"] = map[string]any{"include_usage": true} // gateway needs usage to settle TPM / budget
	}
	out, _ := json.Marshal(m)
	resp, err := g.client.Post(p.URL+"/v1/chat/completions", "application/json", bytes.NewReader(out))
	if err != nil {
		return fwdResult{err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 || resp.StatusCode == 429 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fwdResult{err: fmt.Errorf("%s answered %d: %s", p.Name, resp.StatusCode, strings.TrimSpace(string(b)))}
	}
	g.commitHeaders(w, p, reason, stream, resp.StatusCode)
	res := fwdResult{committed: true, status: resp.StatusCode}
	if !stream {
		b, _ := io.ReadAll(resp.Body)
		res.ttftMs = time.Since(start).Milliseconds()
		var u struct {
			Usage struct {
				Total int64 `json:"total_tokens"`
			} `json:"usage"`
		}
		_ = json.Unmarshal(b, &u)
		res.tokens = u.Usage.Total
		w.Write(b)
		return res
	}
	fl, _ := w.(http.Flusher)
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	streamed := int64(0)
	gotDone := false
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data: ") {
			payload := line[6:]
			if payload == "[DONE]" {
				gotDone = true
			} else {
				var ch struct {
					Usage *struct {
						Total int64 `json:"total_tokens"`
					} `json:"usage"`
					Choices []struct {
						Delta struct {
							Content string `json:"content"`
						} `json:"delta"`
					} `json:"choices"`
				}
				if json.Unmarshal([]byte(payload), &ch) == nil {
					if ch.Usage != nil {
						res.tokens = ch.Usage.Total
					}
					for _, cc := range ch.Choices {
						if cc.Delta.Content != "" {
							if res.ttftMs == 0 {
								res.ttftMs = time.Since(start).Milliseconds()
							}
							streamed += int64(len(strings.Fields(cc.Delta.Content)))
						}
					}
				}
			}
		}
		if _, err := io.WriteString(w, line+"\n"); err != nil {
			res.err = fmt.Errorf("client went away: %w", err)
			break
		}
		if line == "" && fl != nil {
			fl.Flush()
		}
	}
	if !gotDone && res.err == nil {
		// upstream died mid-stream: we cannot switch pools any more, so tell the client and let it retry
		res.err = fmt.Errorf("%s ended the stream early", p.Name)
		io.WriteString(w, `data: {"error":{"message":"upstream pool failed mid-stream; retry the request","type":"server_error","code":"upstream_disconnected"}}`+"\n\n")
		if fl != nil {
			fl.Flush()
		}
	}
	if res.tokens == 0 {
		res.tokens = int64(len(body)/4) + streamed // no usage chunk: charge prompt estimate + streamed tokens
	}
	return res
}

// ---- OpenAI -> Gemini adapter (stands in for the LiteLLM adapter in front of on-prem Gemini)

type oaMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func toGemini(body []byte) ([]byte, int) {
	var in struct {
		Messages  []oaMsg `json:"messages"`
		MaxTokens int     `json:"max_tokens"`
	}
	_ = json.Unmarshal(body, &in)
	type part struct {
		Text string `json:"text"`
	}
	type content struct {
		Role  string `json:"role,omitempty"`
		Parts []part `json:"parts"`
	}
	out := map[string]any{}
	var contents []content
	var sys []part
	for _, m := range in.Messages {
		switch m.Role {
		case "system":
			sys = append(sys, part{m.Content})
		case "assistant":
			contents = append(contents, content{"model", []part{{m.Content}}})
		default:
			contents = append(contents, content{"user", []part{{m.Content}}})
		}
	}
	out["contents"] = contents
	if len(sys) > 0 {
		out["systemInstruction"] = content{Parts: sys}
	}
	if in.MaxTokens > 0 {
		out["generationConfig"] = map[string]any{"maxOutputTokens": in.MaxTokens}
	}
	b, _ := json.Marshal(out)
	return b, in.MaxTokens
}

type gemChunk struct {
	Candidates []struct {
		Content struct {
			Parts []struct {
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
	} `json:"candidates"`
	Usage struct {
		Prompt     int64 `json:"promptTokenCount"`
		Candidates int64 `json:"candidatesTokenCount"`
		Total      int64 `json:"totalTokenCount"`
	} `json:"usageMetadata"`
}

func (gc gemChunk) text() string {
	var sb strings.Builder
	for _, cd := range gc.Candidates {
		for _, p := range cd.Content.Parts {
			sb.WriteString(p.Text)
		}
	}
	return sb.String()
}

func (g *GW) forwardGemini(w http.ResponseWriter, body []byte, model string, p c.Pool, stream bool, reason string, start time.Time) fwdResult {
	gb, _ := toGemini(body)
	url := p.URL + "/v1beta/models/" + model + ":generateContent"
	if stream {
		url = p.URL + "/v1beta/models/" + model + ":streamGenerateContent?alt=sse"
	}
	resp, err := g.client.Post(url, "application/json", bytes.NewReader(gb))
	if err != nil {
		return fwdResult{err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 || resp.StatusCode == 429 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fwdResult{err: fmt.Errorf("%s answered %d: %s", p.Name, resp.StatusCode, strings.TrimSpace(string(b)))}
	}
	id := fmt.Sprintf("chatcmpl-gem-%d", time.Now().UnixNano())
	created := time.Now().Unix()
	g.commitHeaders(w, p, reason, stream, resp.StatusCode)
	res := fwdResult{committed: true, status: resp.StatusCode}
	if !stream {
		var gc gemChunk
		_ = json.NewDecoder(resp.Body).Decode(&gc)
		res.tokens, res.ttftMs = gc.Usage.Total, time.Since(start).Milliseconds()
		json.NewEncoder(w).Encode(map[string]any{
			"id": id, "object": "chat.completion", "created": created, "model": model,
			"choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": gc.text()}, "finish_reason": "length"}},
			"usage":   map[string]any{"prompt_tokens": gc.Usage.Prompt, "completion_tokens": gc.Usage.Candidates, "total_tokens": gc.Usage.Total},
		})
		return res
	}
	fl, _ := w.(http.Flusher)
	send := func(v any) bool {
		b, _ := json.Marshal(v)
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		if fl != nil {
			fl.Flush()
		}
		return true
	}
	chunk := func(delta map[string]any, finish any) map[string]any {
		return map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}}
	}
	send(chunk(map[string]any{"role": "assistant", "content": ""}, nil))
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	var last gemChunk
	finished := false
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var gc gemChunk
		if json.Unmarshal([]byte(line[6:]), &gc) != nil {
			continue
		}
		last = gc
		if t := gc.text(); t != "" {
			if res.ttftMs == 0 {
				res.ttftMs = time.Since(start).Milliseconds()
			}
			if !send(chunk(map[string]any{"content": t}, nil)) {
				res.err = fmt.Errorf("client went away")
				break
			}
		}
		for _, cd := range gc.Candidates {
			if cd.FinishReason != "" {
				finished = true
			}
		}
	}
	res.tokens = last.Usage.Total
	if !finished && res.err == nil {
		res.err = fmt.Errorf("%s ended the stream early", p.Name)
		send(map[string]any{"error": map[string]any{"message": "upstream failed mid-stream; retry the request", "type": "server_error", "code": "upstream_disconnected"}})
		return res
	}
	send(chunk(map[string]any{}, "length"))
	send(map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": model, "choices": []any{},
		"usage": map[string]any{"prompt_tokens": last.Usage.Prompt, "completion_tokens": last.Usage.Candidates, "total_tokens": last.Usage.Total}})
	io.WriteString(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
	return res
}
