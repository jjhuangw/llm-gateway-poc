package main

import (
	"hash/fnv"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	c "llmgw-poc/internal/common"
)

// Snapshot is the in-memory copy of the capacity bus, swapped atomically on every KV update.
type Snapshot struct {
	States map[string]c.PoolState
}

type hyst struct {
	ratio     float64
	highTicks int
	pressure  float64
	down      bool // local pool unhealthy or unknown at the last tick
}

// Router is the Global Router: it only decides which pool a request goes to.
type Router struct {
	cat          *c.Catalog
	pol          c.RouterPolicy
	region, zone string
	snap         atomic.Pointer[Snapshot]

	mu       sync.Mutex
	hyst     map[string]*hyst // per model, keyed by model name
	inflight map[string]*atomic.Int64
}

type Decision struct {
	Model     string
	Primary   c.Pool
	Fallbacks []c.Pool
	Reason    string
}

func NewRouter(cat *c.Catalog, region, zone string) *Router {
	r := &Router{cat: cat, pol: cat.Router, region: region, zone: zone, hyst: map[string]*hyst{}, inflight: map[string]*atomic.Int64{}}
	r.snap.Store(&Snapshot{States: map[string]c.PoolState{}})
	for _, p := range cat.Pools {
		r.inflight[p.Name] = &atomic.Int64{}
	}
	go r.loop()
	return r
}

func (r *Router) Update(st c.PoolState) {
	old := r.snap.Load()
	n := make(map[string]c.PoolState, len(old.States)+1)
	for k, v := range old.States {
		n[k] = v
	}
	n[st.Pool] = st
	r.snap.Store(&Snapshot{States: n})
}

func (r *Router) localPool(model string) (c.Pool, bool) {
	for _, p := range r.cat.PoolsForModel(model) {
		if p.Region == r.region && p.Zone == r.zone {
			return p, true
		}
	}
	return c.Pool{}, false
}

// freshness is 1 for a recent state, decays after stale_after_s and reaches 0 at static_after_s.
func (r *Router) freshness(st c.PoolState, now time.Time) float64 {
	age := st.AgeSeconds(now)
	if age <= r.pol.StaleAfterS {
		return 1
	}
	if age >= r.pol.StaticAfterS {
		return 0
	}
	return 1 - (age-r.pol.StaleAfterS)/(r.pol.StaticAfterS-r.pol.StaleAfterS)
}

// loop is the hysteresis state machine: once a second, per model, move the spill ratio.
func (r *Router) loop() {
	for range time.Tick(time.Second) {
		snap := r.snap.Load()
		now := time.Now()
		r.mu.Lock()
		for _, m := range r.cat.Models() {
			lp, ok := r.localPool(m)
			if !ok {
				continue
			}
			h := r.hyst[m]
			if h == nil {
				h = &hyst{}
				r.hyst[m] = h
			}
			st, ok := snap.States[lp.Name]
			if !ok || !st.Ready || r.freshness(st, now) == 0 {
				h.ratio, h.pressure, h.down = 1, 9, true // local pool gone: send everything elsewhere
				continue
			}
			if h.down {
				// local pool is back. Health is not pressure, so don't make it crawl back from 100%:
				// restart the pressure state machine from a ratio that matches the current pressure.
				h.down, h.highTicks, h.ratio = false, 0, 0
				if st.Pressure > r.pol.SpillEnterPressure {
					h.ratio = r.pol.SpillMax
				}
			}
			h.pressure = st.Pressure
			if st.Pressure > r.pol.SpillEnterPressure {
				h.highTicks++
			} else {
				h.highTicks = 0
			}
			switch {
			case h.highTicks >= r.pol.EnterTicks:
				h.ratio = math.Min(r.pol.SpillMax, h.ratio+r.pol.SpillStepUp)
			case st.Pressure < r.pol.SpillExitPressure:
				h.ratio = math.Max(0, h.ratio-r.pol.SpillStepDown)
			}
			if h.ratio > r.pol.SpillMax && st.Ready {
				h.ratio = r.pol.SpillMax
			}
		}
		r.mu.Unlock()
	}
}

func (r *Router) spillRatio(model string) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h := r.hyst[model]; h != nil {
		return h.ratio
	}
	return 0
}

type cand struct {
	p     c.Pool
	st    c.PoolState
	score float64
}

func (r *Router) score(p c.Pool, st c.PoolState, bytes int, now time.Time) float64 {
	headroom := math.Max(0, 1-st.Pressure) * p.CapacityTPS
	pen := r.pol.WRTT*r.cat.RTT(r.region, p.Region) +
		r.pol.WErr*st.ErrRate +
		r.pol.WInflight*float64(r.inflight[p.Name].Load())
	if p.Region != r.region {
		pen += r.pol.WPayloadPerKB * float64(bytes) / 1024
	}
	return headroom*r.freshness(st, now) - pen
}

// Decide picks the primary pool and up to two fallbacks for one request.
func (r *Router) Decide(model, priority, session string, bytes int, aliasFallback bool) (Decision, bool) {
	if a, ok := r.cat.Aliases[model]; ok {
		d, ok := r.decideModel(a.Primary, priority, session, bytes, true)
		if ok {
			d.Reason = "alias:" + d.Reason
			return d, true
		}
		if aliasFallback {
			for _, fb := range a.Fallback {
				if d, ok := r.decideModel(fb, priority, session, bytes, false); ok {
					d.Reason = "alias-fallback:" + d.Reason
					return d, true
				}
			}
		}
		// no headroom anywhere and no fallback allowed: queue on the primary group anyway
		return r.decideModel(a.Primary, priority, session, bytes, false)
	}
	return r.decideModel(model, priority, session, bytes, false)
}

// decideModel: strict=true means "fail unless some pool of this model has headroom" (used for alias primaries).
func (r *Router) decideModel(model, priority, session string, bytes int, strict bool) (Decision, bool) {
	pools := r.cat.PoolsForModel(model)
	if len(pools) == 0 {
		return Decision{}, false
	}
	snap := r.snap.Load()
	now := time.Now()
	d := Decision{Model: model}

	var healthy, remote []cand
	allStale := true
	for _, p := range pools {
		st, ok := snap.States[p.Name]
		if !ok {
			continue
		}
		f := r.freshness(st, now)
		if f > 0 {
			allStale = false
		}
		if !st.Ready || f == 0 {
			continue
		}
		cd := cand{p: p, st: st, score: r.score(p, st, bytes, now)}
		healthy = append(healthy, cd)
		if priority == "batch" && 1-st.Pressure < r.pol.BatchMinHeadroom {
			continue
		}
		if p.Region == r.region && p.Zone == r.zone {
			continue
		}
		if st.Pressure < r.pol.RemoteMaxPressure {
			remote = append(remote, cd)
		}
	}
	sort.Slice(healthy, func(i, j int) bool { return healthy[i].score > healthy[j].score })

	finish := func(primary c.Pool, reason string) (Decision, bool) {
		d.Primary, d.Reason = primary, reason
		for _, h := range healthy {
			if h.p.Name != primary.Name && len(d.Fallbacks) < 2 {
				d.Fallbacks = append(d.Fallbacks, h.p)
			}
		}
		return d, true
	}

	// fail-static: no fresh capacity data at all (capacity bus down for > static_after_s)
	if allStale {
		if strict {
			return Decision{}, false
		}
		if lp, ok := r.localPool(model); ok {
			return finish(lp, "stale-static-local")
		}
		best := pools[0]
		for _, p := range pools {
			if r.cat.RTT(r.region, p.Region) < r.cat.RTT(r.region, best.Region) {
				best = p
			}
		}
		return finish(best, "stale-static-nearest")
	}

	lp, hasLocal := r.localPool(model)
	var localSt c.PoolState
	localOK := false
	if hasLocal {
		if st, ok := snap.States[lp.Name]; ok && st.Ready && r.freshness(st, now) > 0 {
			localSt, localOK = st, true
		}
	}
	batchBlocked := localOK && priority == "batch" && 1-localSt.Pressure < r.pol.BatchMinHeadroom
	if localOK && !batchBlocked && rand.Float64() >= r.spillRatio(model) {
		if strict && localSt.Pressure >= r.pol.RemoteMaxPressure && len(remote) == 0 {
			return Decision{}, false
		}
		return finish(lp, "local")
	}

	if len(remote) > 0 {
		if session != "" {
			// affinity only among the nearest candidates, so a session sticks to one pool without
			// dragging traffic to a far region while closer pools have room
			near := math.Inf(1)
			for _, cd := range remote {
				near = math.Min(near, r.cat.RTT(r.region, cd.p.Region))
			}
			var sorted []cand
			for _, cd := range remote {
				if r.cat.RTT(r.region, cd.p.Region) == near {
					sorted = append(sorted, cd)
				}
			}
			sort.Slice(sorted, func(i, j int) bool { return sorted[i].p.Name < sorted[j].p.Name })
			h := fnv.New32a()
			h.Write([]byte(session))
			pick := sorted[int(h.Sum32())%len(sorted)]
			if pick.st.Pressure < r.pol.AffinityMaxPress {
				return finish(pick.p, "affinity")
			}
		}
		// power of two choices
		a := remote[rand.Intn(len(remote))]
		b := remote[rand.Intn(len(remote))]
		if b.score > a.score {
			a = b
		}
		reason := "spill-p2c"
		if !hasLocal {
			reason = "no-local-p2c"
		} else if !localOK {
			reason = "local-down-p2c"
		}
		return finish(a.p, reason)
	}
	if strict {
		return Decision{}, false
	}
	if localOK {
		return finish(lp, "local-all-busy")
	}
	if len(healthy) > 0 {
		return finish(healthy[0].p, "least-bad")
	}
	return Decision{}, false
}
