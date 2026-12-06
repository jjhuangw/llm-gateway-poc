// collector scrapes the pools of one region every second, normalises them into a PoolState with a
// single "pressure" number, and publishes it into the NATS KV bucket "pools" (the capacity bus).
// In production it would read the EPP's pool-level metrics instead of each model server.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	c "llmgw-poc/internal/common"
)

func main() {
	region := c.Env("REGION", "hsinchu")
	cat := c.LoadCatalog()
	nc, err := nats.Connect(c.Env("NATS_URL", "nats://nats:4222"), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second))
	c.Must(err, "nats connect")
	js, err := jetstream.New(nc)
	c.Must(err, "jetstream")
	ctx := context.Background()
	var kv jetstream.KeyValue
	for {
		kv, err = js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "pools", TTL: 60 * time.Second, History: 1})
		if err == nil {
			break
		}
		log.Printf("waiting for jetstream: %v", err)
		time.Sleep(time.Second)
	}
	hc := &http.Client{Timeout: 800 * time.Millisecond}
	var mine []c.Pool
	for _, p := range cat.Pools {
		if p.Region == region {
			mine = append(mine, p)
		}
	}
	log.Printf("collector for %s: %d pools", region, len(mine))
	interval := time.Duration(c.EnvInt("INTERVAL_MS", 1000)) * time.Millisecond
	for range time.Tick(interval) {
		for _, p := range mine {
			st := scrape(hc, p)
			b, _ := json.Marshal(st)
			if _, err := kv.Put(ctx, p.Name, b); err != nil {
				log.Printf("kv put %s: %v", p.Name, err)
			}
		}
	}
}

func scrape(hc *http.Client, p c.Pool) c.PoolState {
	st := c.PoolState{Pool: p.Name, Model: p.Model, Region: p.Region, Zone: p.Zone, Engine: p.Engine,
		CapacityTPS: p.CapacityTPS, UpdatedAt: time.Now().UnixMilli(), Pressure: 9}
	resp, err := hc.Get(p.URL + "/metrics")
	if err != nil {
		st.Chaos = "unreachable"
		return st
	}
	defer resp.Body.Close()
	m := map[string]float64{}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		name := line
		if i := strings.IndexAny(line, "{ "); i > 0 {
			name = line[:i]
		}
		f := strings.Fields(line)
		if v, err := strconv.ParseFloat(f[len(f)-1], 64); err == nil {
			m[name] = v
		}
	}
	st.MaxSeqs = m["mock_pool_max_num_seqs"]
	st.TTFTp90 = m["mock_ttft_p90_seconds"]
	st.ErrRate = m["mock_error_rate"]
	switch p.Engine {
	case "vllm":
		st.Running, st.Waiting, st.KVUtil = m["vllm:num_requests_running"], m["vllm:num_requests_waiting"], m["vllm:kv_cache_usage_perc"]
	case "dynamo":
		st.Running, st.Waiting, st.KVUtil = m["dynamo_frontend_inflight_requests"], m["dynamo_frontend_queued_requests"], m["dynamo_kv_usage_perc"]
	case "gemini":
		// Real Gemini exposes no GPU metrics: in production this comes from the gateway's passive signals
		// (in-flight vs adaptive concurrency limit, 429 rate). The mock exposes the same two numbers.
		st.Running, st.MaxSeqs = m["mock_gemini_inflight"], m["mock_gemini_concurrency_limit"]
	}
	failing := m["mock_chaos_failing"] == 1
	if m["mock_chaos_slow_factor"] > 1 {
		st.Chaos = "slow"
	}
	if failing {
		st.Chaos = "failing"
	}
	st.Ready = !failing && st.MaxSeqs > 0
	if st.MaxSeqs > 0 {
		util := st.Running / st.MaxSeqs
		// full slots with no queue reads 0.85: busy but healthy. A queue pushes it above 1.
		st.Pressure = math.Max(util*0.85, st.KVUtil) + 0.5*st.Waiting/st.MaxSeqs
	}
	return st
}
