// loadgen plays the clients. It sends OpenAI-style streaming requests to the single endpoint (the GSLB
// simulator) from different "sites", behaves like an SDK (one retry on 502/503/connection error, no retry
// on 429) and publishes client-side statistics so the console can show what users actually experienced.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	c "llmgw-poc/internal/common"
)

type workload struct {
	Label     string  `json:"label"`
	Site      string  `json:"site"`
	Key       string  `json:"key"`
	Model     string  `json:"model"`
	Workers   int     `json:"workers"`
	RPS       float64 `json:"rps"` // 0 = closed loop (each worker sends back-to-back)
	MaxTokens int     `json:"max_tokens"`
}

func base() []workload {
	return []workload{
		{"新竹 → llama", "hsinchu", "sk-team-a", "llama-3.3-70b-instruct", 4, 0, 150},
		{"台中 → llama", "taichung", "sk-team-a", "llama-3.3-70b-instruct", 4, 0, 150},
		{"高雄 → llama", "kaohsiung", "sk-team-a", "llama-3.3-70b-instruct", 2, 0, 150},
		{"高雄 → gemini", "kaohsiung", "sk-team-a", "gemini-2.5-pro", 2, 0, 150},
		{"新竹 → deepseek(B300)", "hsinchu", "sk-team-a", "deepseek-v3-fp4", 3, 0, 150},
	}
}

var scenarios = map[string]func() []workload{
	"baseline": base,
	"taichung-burst": func() []workload {
		return append(base(), workload{"台中爆量 → llama", "taichung", "sk-team-a", "llama-3.3-70b-instruct", 20, 0, 150})
	},
	"quota": func() []workload {
		return append(base(),
			workload{"team-b 從新竹（RPM 60）", "hsinchu", "sk-team-b", "llama-3.3-70b-instruct", 4, 2, 60},
			workload{"team-b 從台中（RPM 60）", "taichung", "sk-team-b", "llama-3.3-70b-instruct", 4, 2, 60})
	},
	"budget": func() []workload {
		return append(base(), workload{"team-c（預算 $0.02）", "taichung", "sk-team-c", "llama-3.3-70b-instruct", 6, 0, 200})
	},
	"alias": func() []workload {
		return append(base(), workload{"chat-large 爆量（B300 → llama 降級）", "taichung", "sk-team-a", "chat-large", 40, 0, 150})
	},
	"stop": func() []workload { return nil },
}

type stats struct {
	Label     string  `json:"label"`
	Sent      int64   `json:"sent"`
	OK        int64   `json:"ok"`
	R429      int64   `json:"http_429"`
	R5xx      int64   `json:"http_5xx"`
	NetErr    int64   `json:"net_err"`
	MidStream int64   `json:"mid_stream_err"`
	Retries   int64   `json:"retries"`
	Inflight  int64   `json:"inflight"`
	TTFTavgMs float64 `json:"ttft_avg_ms"`
	ttftSum   int64
	ttftN     int64
}

type runner struct {
	endpoint string
	mu       sync.Mutex
	cancel   context.CancelFunc
	name     string
	started  time.Time
	stats    []*stats
	client   *http.Client
}

func main() {
	r := &runner{endpoint: c.Env("ENDPOINT", "http://gslb:8080"), client: &http.Client{Timeout: 5 * time.Minute}}
	if len(os.Args) > 1 { // CLI mode: loadgen <scenario> <seconds>
		secs := 60
		if len(os.Args) > 2 {
			fmt.Sscan(os.Args[2], &secs)
		}
		r.start(os.Args[1])
		for i := 0; i < secs; i++ {
			time.Sleep(time.Second)
			b, _ := json.Marshal(r.snapshot())
			fmt.Println(string(b))
		}
		r.start("stop")
		return
	}
	if url := c.Env("NATS_URL", ""); url != "" {
		nc, err := nats.Connect(url, nats.MaxReconnects(-1), nats.RetryOnFailedConnect(true))
		c.Must(err, "nats")
		go func() {
			for range time.Tick(time.Second) {
				b, _ := json.Marshal(r.snapshot())
				nc.Publish("events.loadgen", b)
			}
		}()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/scenario/", func(w http.ResponseWriter, req *http.Request) {
		name := strings.TrimPrefix(req.URL.Path, "/scenario/")
		if _, ok := scenarios[name]; !ok {
			http.Error(w, "unknown scenario", 404)
			return
		}
		r.start(name)
		c.WriteJSON(w, 200, r.snapshot())
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, req *http.Request) { c.WriteJSON(w, 200, r.snapshot()) })
	addr := ":" + c.Env("PORT", "9000")
	log.Printf("loadgen listening %s, endpoint %s", addr, r.endpoint)
	if s := c.Env("AUTOSTART", ""); s != "" {
		r.start(s)
	}
	log.Fatal(http.ListenAndServe(addr, mux))
}

func (r *runner) snapshot() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []stats
	for _, s := range r.stats {
		cp := stats{Label: s.Label, Sent: atomic.LoadInt64(&s.Sent), OK: atomic.LoadInt64(&s.OK), R429: atomic.LoadInt64(&s.R429),
			R5xx: atomic.LoadInt64(&s.R5xx), NetErr: atomic.LoadInt64(&s.NetErr), MidStream: atomic.LoadInt64(&s.MidStream),
			Retries: atomic.LoadInt64(&s.Retries), Inflight: atomic.LoadInt64(&s.Inflight)}
		if n := atomic.LoadInt64(&s.ttftN); n > 0 {
			cp.TTFTavgMs = float64(atomic.LoadInt64(&s.ttftSum)) / float64(n)
		}
		out = append(out, cp)
	}
	return map[string]any{"scenario": r.name, "elapsed_s": int(time.Since(r.started).Seconds()), "workloads": out}
}

func (r *runner) start(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cancel != nil {
		r.cancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.name, r.started, r.stats = cancel, name, time.Now(), nil
	for _, wl := range scenarios[name]() {
		s := &stats{Label: wl.Label}
		r.stats = append(r.stats, s)
		for i := 0; i < wl.Workers; i++ {
			go r.worker(ctx, wl, s, i)
		}
	}
	log.Printf("scenario %s started", name)
}

func (r *runner) worker(ctx context.Context, wl workload, s *stats, idx int) {
	time.Sleep(time.Duration(idx*137%1000) * time.Millisecond) // spread start
	var interval time.Duration
	if wl.RPS > 0 {
		interval = time.Duration(float64(wl.Workers) / wl.RPS * float64(time.Second))
	}
	for n := 0; ctx.Err() == nil; n++ {
		t0 := time.Now()
		r.once(ctx, wl, s, fmt.Sprintf("%s-%d-%d", wl.Site, idx, n%5))
		if interval > 0 {
			if d := interval - time.Since(t0); d > 0 {
				select {
				case <-ctx.Done():
				case <-time.After(d):
				}
			}
		}
	}
}

func (r *runner) once(ctx context.Context, wl workload, s *stats, session string) {
	body, _ := json.Marshal(map[string]any{
		"model": wl.Model, "stream": true, "max_tokens": wl.MaxTokens,
		"messages": []any{
			map[string]any{"role": "system", "content": "You are a concise assistant for the platform team."},
			map[string]any{"role": "user", "content": "Explain in a few sentences why an LLM gateway should route by GPU headroom. Request from " + wl.Site},
		},
	})
	atomic.AddInt64(&s.Sent, 1)
	atomic.AddInt64(&s.Inflight, 1)
	defer atomic.AddInt64(&s.Inflight, -1)
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			atomic.AddInt64(&s.Retries, 1)
			time.Sleep(200 * time.Millisecond)
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint+"/v1/chat/completions", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+wl.Key)
		req.Header.Set("X-Client-Site", wl.Site)
		req.Header.Set("X-Session-Id", session)
		t0 := time.Now()
		resp, err := r.client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if attempt == 1 {
				atomic.AddInt64(&s.NetErr, 1)
			}
			continue
		}
		if resp.StatusCode == 429 {
			resp.Body.Close()
			atomic.AddInt64(&s.R429, 1)
			wait := time.Second // honour Retry-After like an SDK would, instead of hammering
			if ra, err := time.ParseDuration(resp.Header.Get("Retry-After") + "s"); err == nil && ra > 0 {
				wait = ra
			}
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
			return
		}
		if resp.StatusCode >= 500 {
			resp.Body.Close()
			if attempt == 1 {
				atomic.AddInt64(&s.R5xx, 1)
			}
			continue
		}
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 64<<10), 4<<20)
		done, first := false, false
		for sc.Scan() {
			line := sc.Text()
			if !first && strings.HasPrefix(line, "data: ") && strings.Contains(line, "\"content\":\"") && !strings.Contains(line, "\"content\":\"\"") {
				first = true
				atomic.AddInt64(&s.ttftSum, time.Since(t0).Milliseconds())
				atomic.AddInt64(&s.ttftN, 1)
			}
			if line == "data: [DONE]" {
				done = true
			}
		}
		resp.Body.Close()
		if ctx.Err() != nil {
			return
		}
		if done {
			atomic.AddInt64(&s.OK, 1)
		} else {
			atomic.AddInt64(&s.MidStream, 1)
		}
		return
	}
}
