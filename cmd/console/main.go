// console is the demo dashboard. It listens to the same NATS subjects as the gateways (capacity bus,
// quota broadcast, request events), polls the GSLB simulator and gateways, and pushes one JSON state
// per second to the browser over SSE. It also relays chaos and scenario buttons to internal services.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	c "llmgw-poc/internal/common"
)

//go:embed index.html
var indexHTML []byte

type gwInfo struct {
	Name    string             `json:"name"`
	Region  string             `json:"region"`
	Zone    string             `json:"zone"`
	Healthy bool               `json:"healthy"`
	Served  int64              `json:"served"`
	URL     string             `json:"-"`
	Spill   map[string]float64 `json:"spill"`
}

type state struct {
	mu       sync.Mutex
	pools    map[string]c.PoolState
	events   []c.ReqEvent
	quota    map[string]c.QuotaReport
	quotaAt  map[string]time.Time
	loadgen  json.RawMessage
	gateways []gwInfo
}

func main() {
	cat := c.LoadCatalog()
	keys := c.LoadKeys()
	gslb := c.Env("GSLB_URL", "http://gslb:8080")
	loadgen := c.Env("LOADGEN_URL", "http://loadgen:9000")
	s := &state{pools: map[string]c.PoolState{}, quota: map[string]c.QuotaReport{}, quotaAt: map[string]time.Time{}}

	nc, err := nats.Connect(c.Env("NATS_URL", "nats://nats:4222"), nats.MaxReconnects(-1), nats.RetryOnFailedConnect(true))
	c.Must(err, "nats")
	nc.Subscribe("events.req", func(m *nats.Msg) {
		var e c.ReqEvent
		if json.Unmarshal(m.Data, &e) == nil {
			s.mu.Lock()
			s.events = append(s.events, e)
			cut := time.Now().Add(-30 * time.Second).UnixMilli()
			i := 0
			for i < len(s.events) && s.events[i].TS < cut {
				i++
			}
			s.events = s.events[i:]
			s.mu.Unlock()
		}
	})
	nc.Subscribe("quota.usage", func(m *nats.Msg) {
		var q c.QuotaReport
		if json.Unmarshal(m.Data, &q) == nil {
			s.mu.Lock()
			s.quota[q.Gateway], s.quotaAt[q.Gateway] = q, time.Now()
			s.mu.Unlock()
		}
	})
	nc.Subscribe("events.loadgen", func(m *nats.Msg) {
		s.mu.Lock()
		s.loadgen = append(json.RawMessage(nil), m.Data...)
		s.mu.Unlock()
	})
	go func() {
		ctx := context.Background()
		for {
			js, err := jetstream.New(nc)
			if err == nil {
				var kv jetstream.KeyValue
				if kv, err = js.KeyValue(ctx, "pools"); err == nil {
					var w jetstream.KeyWatcher
					if w, err = kv.WatchAll(ctx); err == nil {
						for e := range w.Updates() {
							if e == nil || e.Operation() != jetstream.KeyValuePut {
								continue
							}
							var st c.PoolState
							if json.Unmarshal(e.Value(), &st) == nil {
								s.mu.Lock()
								s.pools[st.Pool] = st
								s.mu.Unlock()
							}
						}
					}
				}
			}
			time.Sleep(2 * time.Second)
		}
	}()
	hc := &http.Client{Timeout: 800 * time.Millisecond}
	go func() {
		for range time.Tick(time.Second) {
			var gws []gwInfo
			if resp, err := hc.Get(gslb + "/gslb/status"); err == nil {
				var raw []map[string]any
				json.NewDecoder(resp.Body).Decode(&raw)
				resp.Body.Close()
				for _, r := range raw {
					g := gwInfo{Name: fmt.Sprint(r["name"]), Region: fmt.Sprint(r["region"]), Zone: fmt.Sprint(r["zone"]),
						Healthy: r["healthy"] == true, URL: fmt.Sprint(r["url"]), Spill: map[string]float64{}}
					if v, ok := r["served"].(float64); ok {
						g.Served = int64(v)
					}
					if resp, err := hc.Get(g.URL + "/debug/router"); err == nil {
						var d struct {
							Hyst map[string]struct {
								Ratio float64 `json:"spill_ratio"`
							} `json:"hysteresis"`
						}
						json.NewDecoder(resp.Body).Decode(&d)
						resp.Body.Close()
						for m, h := range d.Hyst {
							g.Spill[m] = h.Ratio
						}
					}
					gws = append(gws, g)
				}
			}
			s.mu.Lock()
			s.gateways = gws
			s.mu.Unlock()
		}
	}()

	snapshot := func() map[string]any {
		s.mu.Lock()
		defer s.mu.Unlock()
		now := time.Now()
		var pools []c.PoolState
		for _, p := range cat.Pools {
			if st, ok := s.pools[p.Name]; ok {
				pools = append(pools, st)
			} else {
				pools = append(pools, c.PoolState{Pool: p.Name, Region: p.Region, Zone: p.Zone, Engine: p.Engine, Model: p.Model, Chaos: "no data"})
			}
		}
		ages := map[string]float64{}
		for _, p := range pools {
			if p.UpdatedAt > 0 {
				ages[p.Pool] = p.AgeSeconds(now)
			}
		}
		// global quota view = sum of fresh reports from every gateway
		type kq struct {
			Name     string  `json:"name"`
			RPM      int64   `json:"rpm"`
			TPM      int64   `json:"tpm"`
			Budget   float64 `json:"budget"`
			Req      int64   `json:"req"`
			Tok      int64   `json:"tok"`
			Spend    float64 `json:"spend"`
			Rejected int64   `json:"rejected"`
			ByGW     map[string]int64 `json:"by_gw"`
		}
		var quota []kq
		for _, k := range keys {
			q := kq{Name: k.Name, RPM: k.RPM, TPM: k.TPM, Budget: k.BudgetUSD, ByGW: map[string]int64{}}
			for gw, rep := range s.quota {
				if now.Sub(s.quotaAt[gw]) > 60*time.Second {
					continue
				}
				u := rep.Keys[k.Name]
				q.Req += u.Req
				q.Tok += u.Tok
				q.Spend += u.Spend
				q.Rejected += u.Rejected
				if u.Req > 0 {
					q.ByGW[gw] = u.Req
				}
			}
			quota = append(quota, q)
		}
		flows := map[string]map[string]int{}
		reasons := map[string]int{}
		status := map[string]int{}
		cross := 0
		served := 0
		for _, e := range s.events {
			status[fmt.Sprint(e.Status)]++
			if e.Pool == "" || e.Status >= 400 {
				if e.Status == 429 {
					reasons[e.Decision]++
				}
				continue
			}
			if flows[e.Gateway] == nil {
				flows[e.Gateway] = map[string]int{}
			}
			flows[e.Gateway][e.Pool]++
			reasons[e.Decision]++
			served++
			if e.PoolRegion != e.Region {
				cross++
			}
		}
		recent := s.events
		if len(recent) > 18 {
			recent = recent[len(recent)-18:]
		}
		rr := make([]c.ReqEvent, len(recent))
		for i := range recent {
			rr[len(recent)-1-i] = recent[i]
		}
		var rkeys []string
		for k := range reasons {
			rkeys = append(rkeys, k)
		}
		sort.Strings(rkeys)
		var rlist []map[string]any
		for _, k := range rkeys {
			rlist = append(rlist, map[string]any{"reason": k, "n": reasons[k]})
		}
		return map[string]any{
			"ts": now.UnixMilli(), "pools": pools, "ages": ages, "gateways": s.gateways, "quota": quota,
			"flows": flows, "reasons": rlist, "status": status, "served30": served, "cross30": cross,
			"recent": rr, "loadgen": s.loadgen, "regions": []string{"hsinchu", "taichung", "kaohsiung"},
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	mux.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) { c.WriteJSON(w, 200, snapshot()) })
	mux.HandleFunc("/api/stream", func(w http.ResponseWriter, r *http.Request) {
		fl, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no streaming", 500)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			b, _ := json.Marshal(snapshot())
			if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
				return
			}
			fl.Flush()
			select {
			case <-r.Context().Done():
				return
			case <-t.C:
			}
		}
	})
	mux.HandleFunc("/api/scenario", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("name")
		resp, err := http.Post(loadgen+"/scenario/"+name, "application/json", nil)
		if err != nil {
			http.Error(w, err.Error(), 502)
			return
		}
		resp.Body.Close()
		c.WriteJSON(w, 200, map[string]any{"scenario": name})
	})
	mux.HandleFunc("/api/chaos", func(w http.ResponseWriter, r *http.Request) {
		kind, name, action := r.URL.Query().Get("kind"), r.URL.Query().Get("name"), r.URL.Query().Get("action")
		var target string
		switch kind {
		case "pool":
			if p, ok := cat.Pool(name); ok {
				target = p.URL + "/admin/chaos?action=" + action
			}
		case "gw":
			s.mu.Lock()
			for _, g := range s.gateways {
				if g.Name == name {
					target = g.URL + "/admin/down?on=" + map[string]string{"down": "true", "up": "false"}[action]
				}
			}
			s.mu.Unlock()
		}
		if target == "" {
			http.Error(w, "unknown target", 404)
			return
		}
		resp, err := hc.Post(target, "application/json", nil)
		if err != nil {
			http.Error(w, err.Error(), 502)
			return
		}
		resp.Body.Close()
		c.WriteJSON(w, 200, map[string]any{"ok": true, "target": name, "action": action})
	})
	addr := ":" + c.Env("PORT", "3000")
	log.Printf("console listening %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
