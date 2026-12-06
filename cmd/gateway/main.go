// gateway is one zone's AI Gateway: OpenAI-compatible endpoint, virtual-key auth, quota, the Global
// Router, and a streaming proxy that may switch pools only before the first byte reaches the client.
// In production these are Envoy AI Gateway + ext_authz (quota) + ext_proc (router); the POC keeps them
// in one Go process so the mechanisms can be demonstrated without Envoy.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	c "llmgw-poc/internal/common"
)

type GW struct {
	name, region, zone string
	cat                *c.Catalog
	router             *Router
	quota              *Quota
	nc                 *nats.Conn
	down               atomic.Bool
	client             *http.Client
}

func main() {
	g := &GW{
		name:   c.Env("GW_NAME", "gw-hsinchu-fz1"),
		region: c.Env("REGION", "hsinchu"),
		zone:   c.Env("ZONE", "fz1"),
		cat:    c.LoadCatalog(),
	}
	nc, err := nats.Connect(c.Env("NATS_URL", "nats://nats:4222"), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second), nats.RetryOnFailedConnect(true))
	c.Must(err, "nats connect")
	g.nc = nc
	g.router = NewRouter(g.cat, g.region, g.zone)
	// quota reports are per process, so several replicas of one zone's gateway don't overwrite each other
	host, _ := os.Hostname()
	g.quota = NewQuota(g.name+"/"+host, nc, c.LoadKeys())
	g.client = &http.Client{Transport: &http.Transport{
		MaxIdleConnsPerHost:   64,
		ResponseHeaderTimeout: 60 * time.Second, // TTFT budget incl. queueing
		DialContext:           (&netDialer).DialContext,
	}}
	go g.watchPools()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", g.handleChat)
	mux.HandleFunc("/v1/models", g.handleModels)
	mux.HandleFunc("/healthz/ready", g.handleReady)
	mux.HandleFunc("/admin/down", func(w http.ResponseWriter, r *http.Request) {
		g.down.Store(r.URL.Query().Get("on") != "false")
		c.WriteJSON(w, 200, map[string]any{"gateway": g.name, "down": g.down.Load()})
	})
	mux.HandleFunc("/debug/router", func(w http.ResponseWriter, r *http.Request) {
		g.router.mu.Lock()
		h := map[string]any{}
		for m, v := range g.router.hyst {
			h[m] = map[string]any{"spill_ratio": v.ratio, "local_pressure": v.pressure}
		}
		g.router.mu.Unlock()
		c.WriteJSON(w, 200, map[string]any{"gateway": g.name, "hysteresis": h, "snapshot": g.router.snap.Load().States})
	})
	addr := ":" + c.Env("PORT", "8080")
	log.Printf("gateway %s (%s/%s) listening %s", g.name, g.region, g.zone, addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}

// watchPools keeps the router's snapshot in sync with the NATS KV capacity bucket.
func (g *GW) watchPools() {
	ctx := context.Background()
	for {
		js, err := jetstream.New(g.nc)
		if err == nil {
			var kv jetstream.KeyValue
			kv, err = js.KeyValue(ctx, "pools")
			if err == nil {
				var w jetstream.KeyWatcher
				w, err = kv.WatchAll(ctx)
				if err == nil {
					for e := range w.Updates() {
						if e == nil || e.Operation() != jetstream.KeyValuePut {
							continue
						}
						var st c.PoolState
						if json.Unmarshal(e.Value(), &st) == nil {
							g.router.Update(st)
						}
					}
				}
			}
		}
		log.Printf("pool watch ended (%v), retrying", err)
		time.Sleep(2 * time.Second)
	}
}

func (g *GW) handleReady(w http.ResponseWriter, r *http.Request) {
	if g.down.Load() {
		http.Error(w, "admin down", 503)
		return
	}
	now := time.Now()
	for _, st := range g.router.snap.Load().States {
		if st.Ready && st.AgeSeconds(now) < g.cat.Router.StaticAfterS {
			w.Write([]byte("ready"))
			return
		}
	}
	// No fresh capacity data (the control plane may be down). That must not take the data plane out:
	// probe the pools directly and stay ready if any of them answers.
	hc := &http.Client{Timeout: 300 * time.Millisecond}
	for _, p := range g.cat.Pools {
		if resp, err := hc.Get(p.URL + "/healthz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				w.Write([]byte("ready (capacity data stale, pools reachable)"))
				return
			}
		}
	}
	http.Error(w, "no pool reachable", 503)
}

func (g *GW) handleModels(w http.ResponseWriter, r *http.Request) {
	var data []any
	for _, m := range g.cat.Models() {
		data = append(data, map[string]any{"id": m, "object": "model", "owned_by": "llm-gateway-poc"})
	}
	c.WriteJSON(w, 200, map[string]any{"object": "list", "data": data})
}

func (g *GW) publish(ev c.ReqEvent) {
	ev.TS, ev.Gateway, ev.Region, ev.Zone = time.Now().UnixMilli(), g.name, g.region, g.zone
	b, _ := json.Marshal(ev)
	_ = g.nc.Publish("events.req", b)
}

type chatReq struct {
	Model     string            `json:"model"`
	Messages  []json.RawMessage `json:"messages"`
	MaxTokens int               `json:"max_tokens"`
	Stream    bool              `json:"stream"`
}

func (g *GW) handleChat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if g.down.Load() {
		c.OpenAIError(w, 503, "server_error", "gateway_down", "gateway is administratively down")
		return
	}
	if r.Method != http.MethodPost {
		c.OpenAIError(w, 405, "invalid_request_error", "method", "POST only")
		return
	}
	apiKey := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	key, ok := g.quota.Lookup(apiKey)
	if !ok {
		c.OpenAIError(w, 401, "invalid_request_error", "invalid_api_key", "unknown virtual key")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
	if err != nil {
		c.OpenAIError(w, 400, "invalid_request_error", "read", err.Error())
		return
	}
	var req chatReq
	if err := json.Unmarshal(body, &req); err != nil {
		c.OpenAIError(w, 400, "invalid_request_error", "bad_json", err.Error())
		return
	}
	if !key.Allows(req.Model) {
		c.OpenAIError(w, 403, "invalid_request_error", "model_not_allowed", "key may not use "+req.Model)
		return
	}
	priority := key.Priority
	if p := r.Header.Get("X-Priority"); p != "" {
		priority = p
	}
	ev := c.ReqEvent{Key: key.Name, Model: req.Model}

	dec, ok := g.router.Decide(req.Model, priority, r.Header.Get("X-Session-Id"), len(body), key.AliasFallback)
	if !ok {
		ev.Status, ev.Decision = 404, "unknown-model"
		g.publish(ev)
		c.OpenAIError(w, 404, "invalid_request_error", "model_not_found", "no pool serves "+req.Model)
		return
	}

	// --- quota: estimate tokens, price at the most expensive candidate, reserve
	promptTok := int64(len(body) / 4)
	maxTok := int64(req.MaxTokens)
	if maxTok <= 0 {
		maxTok = 256
	}
	estTok := promptTok + int64(math.Min(float64(maxTok), 2048))
	maxPrice := dec.Primary.PricePer1K
	for _, f := range dec.Fallbacks {
		maxPrice = math.Max(maxPrice, f.PricePer1K)
	}
	estCost := float64(estTok) / 1000 * maxPrice
	v := g.quota.Reserve(key, estTok, estCost)
	if !v.OK {
		ev.Status, ev.Decision = 429, "quota:"+v.Code
		g.publish(ev)
		w.Header().Set("Retry-After", "1")
		c.OpenAIError(w, 429, "rate_limit_error", v.Code, v.Msg)
		return
	}
	w.Header().Set("X-Ratelimit-Limit-Requests", fmt.Sprint(key.RPM))
	w.Header().Set("X-Ratelimit-Remaining-Requests", fmt.Sprint(max64(0, v.RemainReq)))
	w.Header().Set("X-Ratelimit-Limit-Tokens", fmt.Sprint(key.TPM))
	w.Header().Set("X-Ratelimit-Remaining-Tokens", fmt.Sprint(max64(0, v.RemainTok)))

	// --- forward, trying fallbacks only while nothing has been written to the client
	attempts := append([]c.Pool{dec.Primary}, dec.Fallbacks...)
	var res fwdResult
	for i, p := range attempts {
		ev.Attempts = i + 1
		reason := dec.Reason
		if i > 0 {
			reason = "retry-before-first-byte"
		}
		res = g.forward(w, body, dec.Model, p, req.Stream, reason, start)
		if res.committed {
			ev.Pool, ev.PoolRegion, ev.Decision = p.Name, p.Region, reason
			break
		}
		log.Printf("attempt %d to %s failed before first byte: %v", i+1, p.Name, res.err)
		ev.Error = fmt.Sprint(res.err)
	}
	actualCost := 0.0
	if res.committed {
		pool, _ := g.cat.Pool(ev.Pool)
		actualCost = float64(res.tokens) / 1000 * pool.PricePer1K
	}
	g.quota.Settle(key, estTok, res.tokens, estCost, actualCost)
	ev.Tokens, ev.Cost, ev.TTFTms, ev.DurMs = res.tokens, actualCost, res.ttftMs, time.Since(start).Milliseconds()
	if !res.committed {
		ev.Status, ev.Decision = 503, dec.Reason
		ev.Pool, ev.PoolRegion = dec.Primary.Name, dec.Primary.Region
		g.publish(ev)
		c.OpenAIError(w, 503, "server_error", "no_pool_available", "all candidate pools failed: "+ev.Error)
		return
	}
	ev.Status = res.status
	if res.err != nil {
		ev.Error = res.err.Error()
	} else {
		ev.Error = ""
	}
	g.publish(ev)
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
