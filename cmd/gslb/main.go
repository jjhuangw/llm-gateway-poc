// gslb stands in for k8gb so the demo runs on one machine. k8gb answers DNS with the VIP of the nearest
// healthy zone and never sits in the data path; this simulator does the same selection but proxies the
// request, picking the client's "site" from the X-Client-Site header instead of the client's subnet.
package main

import (
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	c "llmgw-poc/internal/common"
)

type target struct {
	Name    string `json:"name"`
	Region  string `json:"region"`
	Zone    string `json:"zone"`
	Healthy bool   `json:"healthy"`
	url     *url.URL
	proxy   *httputil.ReverseProxy
	served  atomic.Int64
}

func main() {
	cat := c.LoadCatalog()
	// GATEWAYS=gw-hsinchu-fz1=hsinchu/fz1=http://gw-hsinchu-fz1:8080,...
	var targets []*target
	for _, spec := range strings.Split(c.Env("GATEWAYS", ""), ",") {
		parts := strings.SplitN(strings.TrimSpace(spec), "=", 3)
		if len(parts) != 3 {
			continue
		}
		rz := strings.SplitN(parts[1], "/", 2)
		u, err := url.Parse(parts[2])
		c.Must(err, "gateway url")
		t := &target{Name: parts[0], Region: rz[0], Zone: rz[1], url: u}
		t.proxy = httputil.NewSingleHostReverseProxy(u)
		t.proxy.FlushInterval = -1
		targets = append(targets, t)
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].Name < targets[j].Name })
	var mu sync.RWMutex
	for _, t := range targets {
		t := t
		t.proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
			// passive health: a connection failure takes the gateway out at once, the way a client
			// with several DNS answers moves on to the next address, instead of waiting for the next probe
			mu.Lock()
			t.Healthy = false
			mu.Unlock()
			c.OpenAIError(w, 502, "server_error", "gateway_unreachable", err.Error())
		}
	}
	hc := &http.Client{Timeout: 700 * time.Millisecond}
	check := func() {
		for _, t := range targets {
			resp, err := hc.Get(t.url.String() + "/healthz/ready")
			ok := err == nil && resp.StatusCode == 200
			if resp != nil {
				resp.Body.Close()
			}
			mu.Lock()
			if t.Healthy != ok {
				log.Printf("%s healthy=%v", t.Name, ok)
			}
			t.Healthy = ok
			mu.Unlock()
		}
	}
	check()
	go func() {
		for range time.Tick(time.Second) {
			check()
		}
	}()
	var rr atomic.Uint64
	pick := func(site string) *target {
		mu.RLock()
		defer mu.RUnlock()
		for _, region := range cat.RegionsByDistance(site) {
			var healthy []*target
			for _, t := range targets {
				if t.Region == region && t.Healthy {
					healthy = append(healthy, t)
				}
			}
			if len(healthy) > 0 {
				return healthy[int(rr.Add(1))%len(healthy)]
			}
		}
		// every probe failing usually means the probes are wrong, not every gateway: answer with the
		// nearest region anyway, as DNS-based GSLBs do when all records are unhealthy
		for _, region := range cat.RegionsByDistance(site) {
			for _, t := range targets {
				if t.Region == region {
					return t
				}
			}
		}
		return nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/gslb/status", func(w http.ResponseWriter, r *http.Request) {
		mu.RLock()
		defer mu.RUnlock()
		var out []map[string]any
		for _, t := range targets {
			out = append(out, map[string]any{"name": t.Name, "region": t.Region, "zone": t.Zone, "healthy": t.Healthy, "served": t.served.Load(), "url": t.url.String()})
		}
		c.WriteJSON(w, 200, out)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		site := r.Header.Get("X-Client-Site")
		if _, ok := cat.Regions[site]; !ok {
			site = c.Env("DEFAULT_SITE", "hsinchu")
		}
		t := pick(site)
		if t == nil {
			c.OpenAIError(w, 503, "server_error", "no_healthy_gateway", "no healthy gateway in any region")
			return
		}
		t.served.Add(1)
		w.Header().Set("X-Entry-Gateway", t.Name)
		t.proxy.ServeHTTP(w, r)
	})
	addr := ":" + c.Env("PORT", "8080")
	log.Printf("gslb simulator listening %s with %d gateways", addr, len(targets))
	log.Fatal(http.ListenAndServe(addr, mux))
}
