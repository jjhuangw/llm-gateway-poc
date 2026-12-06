// mockllm simulates one GPU pool (a whole InferencePool, a Dynamo deployment, or the on-prem Gemini endpoint).
// It has a fixed number of decode slots, a waiting queue, a simulated KV cache and real SSE streaming,
// and exposes Prometheus-style metrics so the capacity collector has something realistic to scrape.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	c "llmgw-poc/internal/common"
)

type pool struct {
	name, engine, model string
	maxSeqs, queueLimit int
	tpsPerSeq           float64
	prefillTPS          float64
	kvTokens            float64

	mu      sync.Mutex
	cond    *sync.Cond
	running int
	waiting int
	kvUsed  float64
	ttfts   []float64 // last N TTFT samples (seconds)
	results []bool    // last N outcomes, true = error

	fail atomic.Bool
	slow atomic.Uint64 // math.Float64bits of slowdown factor
	served, rejected atomic.Int64
}

var words = strings.Fields("the gateway routes each request to the pool with the most headroom while quota stays local and the control plane only carries tiny capacity updates across regions so payloads never hairpin through a central site")

func main() {
	p := &pool{
		name:       c.Env("POOL_NAME", "pool"),
		engine:     c.Env("ENGINE", "vllm"),
		model:      c.Env("MODEL", "llama-3.3-70b-instruct"),
		maxSeqs:    c.EnvInt("MAX_SEQS", 8),
		queueLimit: c.EnvInt("QUEUE_LIMIT", 64),
		tpsPerSeq:  c.EnvFloat("TPS_PER_SEQ", 50),
		prefillTPS: c.EnvFloat("PREFILL_TPS", 8000),
		kvTokens:   c.EnvFloat("KV_TOKENS", 12000),
	}
	p.cond = sync.NewCond(&p.mu)
	p.slow.Store(math.Float64bits(1))

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", p.handleOpenAI)
	mux.HandleFunc("/v1beta/models/", p.handleGemini)
	mux.HandleFunc("/metrics", p.handleMetrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if p.fail.Load() {
			http.Error(w, "chaos: failing", 503)
			return
		}
		w.Write([]byte("ok"))
	})
	mux.HandleFunc("/admin/chaos", p.handleChaos)
	addr := ":" + c.Env("PORT", "8000")
	log.Printf("mockllm %s engine=%s model=%s slots=%d tps/seq=%.0f listening %s", p.name, p.engine, p.model, p.maxSeqs, p.tpsPerSeq, addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}

func (p *pool) slowFactor() float64 { return math.Float64frombits(p.slow.Load()) }

func (p *pool) handleChaos(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Query().Get("action") {
	case "fail":
		p.fail.Store(true)
	case "slow":
		p.slow.Store(math.Float64bits(4))
	case "recover":
		p.fail.Store(false)
		p.slow.Store(math.Float64bits(1))
	}
	c.WriteJSON(w, 200, map[string]any{"pool": p.name, "fail": p.fail.Load(), "slow": p.slowFactor()})
}

func (p *pool) record(ttft float64, isErr bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if ttft >= 0 {
		p.ttfts = append(p.ttfts, ttft)
		if len(p.ttfts) > 100 {
			p.ttfts = p.ttfts[1:]
		}
	}
	p.results = append(p.results, isErr)
	if len(p.results) > 100 {
		p.results = p.results[1:]
	}
}

// admit blocks until a decode slot is free. Returns false if the queue is full.
// The Gemini engine has no queue: it answers 429 once its concurrency limit is reached.
func (p *pool) admit(promptTok float64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running >= p.maxSeqs {
		if p.engine == "gemini" || p.waiting >= p.queueLimit {
			return false
		}
		p.waiting++
		for p.running >= p.maxSeqs {
			p.cond.Wait()
		}
		p.waiting--
	}
	p.running++
	p.kvUsed += promptTok
	return true
}

func (p *pool) release(kv float64) {
	p.mu.Lock()
	p.running--
	p.kvUsed -= kv
	if p.kvUsed < 0 {
		p.kvUsed = 0
	}
	p.mu.Unlock()
	p.cond.Signal()
}

func (p *pool) addKV(n float64) {
	p.mu.Lock()
	p.kvUsed += n
	p.mu.Unlock()
}

// generate runs prefill and decode, calling emit with batches of text. It returns completion tokens.
func (p *pool) generate(promptTok float64, maxTok int, emit func(text string, n int) bool) (int, float64) {
	start := time.Now()
	sf := p.slowFactor()
	time.Sleep(time.Duration(promptTok / p.prefillTPS * sf * float64(time.Second)))
	ttft := -1.0
	tick := 100 * time.Millisecond
	perTick := p.tpsPerSeq * tick.Seconds() / sf
	done, acc := 0, 0.0
	for done < maxTok {
		time.Sleep(tick)
		acc += perTick
		n := int(acc)
		if n == 0 {
			continue
		}
		acc -= float64(n)
		if done+n > maxTok {
			n = maxTok - done
		}
		var sb strings.Builder
		for i := 0; i < n; i++ {
			sb.WriteString(words[(done+i)%len(words)])
			sb.WriteByte(' ')
		}
		if ttft < 0 {
			ttft = time.Since(start).Seconds()
		}
		done += n
		p.addKV(float64(n))
		if !emit(sb.String(), n) {
			break
		}
		if p.fail.Load() {
			break
		}
	}
	return done, ttft
}

type oaReq struct {
	Model         string `json:"model"`
	Messages      []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
	MaxTokens     int  `json:"max_tokens"`
	Stream        bool `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

func estimateTokens(s string) float64 { return math.Max(1, float64(len(s))/4) }

func clampMax(n int) int {
	if n <= 0 {
		return 200
	}
	if n > 2048 {
		return 2048
	}
	return n
}

func (p *pool) handleOpenAI(w http.ResponseWriter, r *http.Request) {
	if p.engine == "gemini" {
		http.Error(w, "this endpoint speaks the Gemini API", 404)
		return
	}
	var req oaReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		c.OpenAIError(w, 400, "invalid_request_error", "bad_json", err.Error())
		return
	}
	if p.fail.Load() {
		p.record(-1, true)
		c.OpenAIError(w, 503, "server_error", "pool_failing", "chaos: pool is failing")
		return
	}
	prompt := 0.0
	for _, m := range req.Messages {
		prompt += estimateTokens(m.Content)
	}
	if !p.admit(prompt) {
		p.rejected.Add(1)
		p.record(-1, true)
		c.OpenAIError(w, 503, "server_error", "queue_full", "pool queue is full")
		return
	}
	maxTok := clampMax(req.MaxTokens)
	id := fmt.Sprintf("chatcmpl-%d", rand.Int63())
	created := time.Now().Unix()
	kv := prompt
	defer func() { p.release(kv) }()

	if !req.Stream {
		var sb strings.Builder
		n, ttft := p.generate(prompt, maxTok, func(t string, n int) bool { sb.WriteString(t); kv += float64(n); return true })
		p.served.Add(1)
		p.record(ttft, false)
		c.WriteJSON(w, 200, map[string]any{
			"id": id, "object": "chat.completion", "created": created, "model": p.model,
			"choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": sb.String()}, "finish_reason": "length"}},
			"usage":   map[string]any{"prompt_tokens": int(prompt), "completion_tokens": n, "total_tokens": int(prompt) + n},
		})
		return
	}
	fl, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(200)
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
		return map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": p.model,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}}
	}
	send(chunk(map[string]any{"role": "assistant", "content": ""}, nil))
	n, ttft := p.generate(prompt, maxTok, func(t string, k int) bool {
		kv += float64(k)
		return send(chunk(map[string]any{"content": t}, nil))
	})
	if p.fail.Load() {
		// simulate a pool dying mid-stream: cut the connection without a proper end
		p.record(ttft, true)
		return
	}
	send(chunk(map[string]any{}, "length"))
	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		send(map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": p.model, "choices": []any{},
			"usage": map[string]any{"prompt_tokens": int(prompt), "completion_tokens": n, "total_tokens": int(prompt) + n}})
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
	p.served.Add(1)
	p.record(ttft, false)
}

// ---- Gemini-style API: POST /v1beta/models/{model}:generateContent | :streamGenerateContent?alt=sse

type gemReq struct {
	Contents []struct {
		Role  string `json:"role"`
		Parts []struct {
			Text string `json:"text"`
		} `json:"parts"`
	} `json:"contents"`
	SystemInstruction *struct {
		Parts []struct {
			Text string `json:"text"`
		} `json:"parts"`
	} `json:"systemInstruction"`
	GenerationConfig struct {
		MaxOutputTokens int `json:"maxOutputTokens"`
	} `json:"generationConfig"`
}

func gemErr(w http.ResponseWriter, code int, status, msg string) {
	c.WriteJSON(w, code, map[string]any{"error": map[string]any{"code": code, "status": status, "message": msg}})
}

func (p *pool) handleGemini(w http.ResponseWriter, r *http.Request) {
	if p.engine != "gemini" {
		http.Error(w, "this endpoint speaks the OpenAI API", 404)
		return
	}
	stream := strings.HasSuffix(r.URL.Path, ":streamGenerateContent")
	var req gemReq
	body, _ := io.ReadAll(r.Body)
	if err := json.Unmarshal(body, &req); err != nil {
		gemErr(w, 400, "INVALID_ARGUMENT", err.Error())
		return
	}
	if p.fail.Load() {
		p.record(-1, true)
		gemErr(w, 503, "UNAVAILABLE", "chaos: endpoint failing")
		return
	}
	prompt := 0.0
	for _, ct := range req.Contents {
		for _, pt := range ct.Parts {
			prompt += estimateTokens(pt.Text)
		}
	}
	if req.SystemInstruction != nil {
		for _, pt := range req.SystemInstruction.Parts {
			prompt += estimateTokens(pt.Text)
		}
	}
	if !p.admit(prompt) {
		p.rejected.Add(1)
		p.record(-1, true)
		gemErr(w, 429, "RESOURCE_EXHAUSTED", "concurrency limit reached")
		return
	}
	kv := prompt
	defer func() { p.release(kv) }()
	maxTok := clampMax(req.GenerationConfig.MaxOutputTokens)
	usage := func(n int) map[string]any {
		return map[string]any{"promptTokenCount": int(prompt), "candidatesTokenCount": n, "totalTokenCount": int(prompt) + n}
	}
	cand := func(t string, finish string) []any {
		m := map[string]any{"content": map[string]any{"role": "model", "parts": []any{map[string]any{"text": t}}}, "index": 0}
		if finish != "" {
			m["finishReason"] = finish
		}
		return []any{m}
	}
	if !stream {
		var sb strings.Builder
		n, ttft := p.generate(prompt, maxTok, func(t string, k int) bool { sb.WriteString(t); kv += float64(k); return true })
		p.served.Add(1)
		p.record(ttft, false)
		c.WriteJSON(w, 200, map[string]any{"candidates": cand(sb.String(), "MAX_TOKENS"), "usageMetadata": usage(n), "modelVersion": p.model})
		return
	}
	fl, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(200)
	sent := 0
	n, ttft := p.generate(prompt, maxTok, func(t string, k int) bool {
		kv += float64(k)
		sent += k
		b, _ := json.Marshal(map[string]any{"candidates": cand(t, ""), "usageMetadata": usage(sent), "modelVersion": p.model})
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		if fl != nil {
			fl.Flush()
		}
		return true
	})
	if p.fail.Load() {
		p.record(ttft, true)
		return
	}
	b, _ := json.Marshal(map[string]any{"candidates": cand("", "MAX_TOKENS"), "usageMetadata": usage(n), "modelVersion": p.model})
	fmt.Fprintf(w, "data: %s\n\n", b)
	if fl != nil {
		fl.Flush()
	}
	p.served.Add(1)
	p.record(ttft, false)
}

// ---- metrics. vLLM names follow vLLM's exporter; dynamo_* and mock_* names are invented for this POC.

func (p *pool) handleMetrics(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	running, waiting := p.running, p.waiting
	kv := math.Min(1, p.kvUsed/p.kvTokens)
	ttfts := append([]float64(nil), p.ttfts...)
	errs := 0
	for _, e := range p.results {
		if e {
			errs++
		}
	}
	nres := len(p.results)
	p.mu.Unlock()
	p90 := 0.0
	if len(ttfts) > 0 {
		sort.Float64s(ttfts)
		p90 = ttfts[int(float64(len(ttfts)-1)*0.9)]
	}
	errRate := 0.0
	if nres > 0 {
		errRate = float64(errs) / float64(nres)
	}
	lbl := fmt.Sprintf(`{model_name=%q}`, p.model)
	var sb strings.Builder
	switch p.engine {
	case "vllm":
		fmt.Fprintf(&sb, "vllm:num_requests_running%s %d\n", lbl, running)
		fmt.Fprintf(&sb, "vllm:num_requests_waiting%s %d\n", lbl, waiting)
		fmt.Fprintf(&sb, "vllm:kv_cache_usage_perc%s %.4f\n", lbl, kv)
	case "dynamo":
		fmt.Fprintf(&sb, "dynamo_frontend_inflight_requests%s %d\n", lbl, running)
		fmt.Fprintf(&sb, "dynamo_frontend_queued_requests%s %d\n", lbl, waiting)
		fmt.Fprintf(&sb, "dynamo_kv_usage_perc%s %.4f\n", lbl, kv)
	case "gemini":
		fmt.Fprintf(&sb, "mock_gemini_inflight%s %d\n", lbl, running)
		fmt.Fprintf(&sb, "mock_gemini_concurrency_limit%s %d\n", lbl, p.maxSeqs)
	}
	fmt.Fprintf(&sb, "mock_pool_max_num_seqs%s %d\n", lbl, p.maxSeqs)
	fmt.Fprintf(&sb, "mock_ttft_p90_seconds%s %.3f\n", lbl, p90)
	fmt.Fprintf(&sb, "mock_error_rate%s %.3f\n", lbl, errRate)
	fmt.Fprintf(&sb, "mock_chaos_failing%s %d\n", lbl, b2i(p.fail.Load()))
	fmt.Fprintf(&sb, "mock_chaos_slow_factor%s %.1f\n", lbl, p.slowFactor())
	fmt.Fprintf(&sb, "mock_requests_served_total%s %d\n", lbl, p.served.Load())
	fmt.Fprintf(&sb, "mock_requests_rejected_total%s %d\n", lbl, p.rejected.Load())
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	w.Write([]byte(sb.String()))
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
