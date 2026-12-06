package main

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	c "llmgw-poc/internal/common"
)

// window is a 60-second sliding window of per-second buckets.
type window struct {
	buckets [60]int64
	stamps  [60]int64
}

func (w *window) add(now, v int64) {
	i := now % 60
	if w.stamps[i] != now {
		w.stamps[i], w.buckets[i] = now, 0
	}
	w.buckets[i] += v
}

func (w *window) sum(now int64) int64 {
	var s int64
	for i := range w.buckets {
		if now-w.stamps[i] < 60 {
			s += w.buckets[i]
		}
	}
	return s
}

type keyState struct {
	req, tok window
	spend    float64
	rejected int64
}

type remote struct {
	at   time.Time
	keys map[string]c.QuotaUsage
}

// Quota enforces RPM / TPM / budget locally and learns other gateways' usage from a 1 s broadcast.
// No call on the request path ever leaves this process.
type Quota struct {
	gw     string
	nc     *nats.Conn
	mu     sync.Mutex
	local  map[string]*keyState
	remote map[string]remote
	keys   map[string]c.Key
}

func NewQuota(gw string, nc *nats.Conn, keys []c.Key) *Quota {
	q := &Quota{gw: gw, nc: nc, local: map[string]*keyState{}, remote: map[string]remote{}, keys: map[string]c.Key{}}
	for _, k := range keys {
		q.keys[k.Key] = k
		q.local[k.Name] = &keyState{}
	}
	_, err := nc.Subscribe("quota.usage", func(m *nats.Msg) {
		var rep c.QuotaReport
		if json.Unmarshal(m.Data, &rep) != nil || rep.Gateway == gw {
			return
		}
		q.mu.Lock()
		q.remote[rep.Gateway] = remote{at: time.Now(), keys: rep.Keys}
		q.mu.Unlock()
	})
	c.Must(err, "subscribe quota.usage")
	go q.broadcast()
	return q
}

func (q *Quota) broadcast() {
	for range time.Tick(time.Second) {
		now := time.Now().Unix()
		rep := c.QuotaReport{Gateway: q.gw, TS: time.Now().UnixMilli(), Keys: map[string]c.QuotaUsage{}}
		q.mu.Lock()
		for name, ks := range q.local {
			rep.Keys[name] = c.QuotaUsage{Req: ks.req.sum(now), Tok: ks.tok.sum(now), Spend: ks.spend, Rejected: ks.rejected}
		}
		q.mu.Unlock()
		b, _ := json.Marshal(rep)
		if err := q.nc.Publish("quota.usage", b); err != nil {
			log.Printf("quota broadcast: %v", err)
		}
	}
}

func (q *Quota) Lookup(apiKey string) (c.Key, bool) {
	k, ok := q.keys[apiKey]
	return k, ok
}

// remoteSum adds up what other gateways reported. Reports older than 60 s are dropped:
// a dead gateway's usage ages out with the window, so the survivors get the full limit back.
func (q *Quota) remoteSum(name string) (req, tok int64, spend float64) {
	for gw, r := range q.remote {
		if time.Since(r.at) > 60*time.Second {
			delete(q.remote, gw)
			continue
		}
		u := r.keys[name]
		req, tok, spend = req+u.Req, tok+u.Tok, spend+u.Spend
	}
	return
}

type Verdict struct {
	OK                   bool
	Code, Msg            string
	RemainReq, RemainTok int64
}

// Reserve checks all three limits against the global view and, if allowed, books the request
// and its estimated tokens and cost. Settle corrects them once the real usage is known.
func (q *Quota) Reserve(k c.Key, estTok int64, estCost float64) Verdict {
	now := time.Now().Unix()
	q.mu.Lock()
	defer q.mu.Unlock()
	ks := q.local[k.Name]
	rr, rt, rs := q.remoteSum(k.Name)
	req := ks.req.sum(now) + rr
	tok := ks.tok.sum(now) + rt
	spend := ks.spend + rs
	v := Verdict{OK: true, RemainReq: k.RPM - req - 1, RemainTok: k.TPM - tok - estTok}
	switch {
	case req+1 > k.RPM:
		v = Verdict{Code: "rate_limit_exceeded", Msg: "RPM limit reached (global view across gateways)"}
	case tok+estTok > k.TPM:
		v = Verdict{Code: "rate_limit_exceeded", Msg: "TPM limit reached (global view across gateways)"}
	case spend+estCost > k.BudgetUSD:
		v = Verdict{Code: "insufficient_quota", Msg: "budget exhausted"}
	}
	if !v.OK {
		ks.rejected++
		return v
	}
	ks.req.add(now, 1)
	ks.tok.add(now, estTok)
	ks.spend += estCost
	return v
}

func (q *Quota) Settle(k c.Key, estTok, actualTok int64, estCost, actualCost float64) {
	now := time.Now().Unix()
	q.mu.Lock()
	defer q.mu.Unlock()
	ks := q.local[k.Name]
	ks.tok.add(now, actualTok-estTok)
	ks.spend += actualCost - estCost
	if ks.spend < 0 {
		ks.spend = 0
	}
}
