// Package common holds the config types and wire formats shared by every POC component.
package common

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

type Region struct {
	RTTms map[string]float64 `yaml:"rtt_ms"`
}

type Pool struct {
	Name        string  `yaml:"name" json:"name"`
	Region      string  `yaml:"region" json:"region"`
	Zone        string  `yaml:"zone" json:"zone"`
	Engine      string  `yaml:"engine" json:"engine"`
	Model       string  `yaml:"model" json:"model"`
	URL         string  `yaml:"url" json:"-"`
	CapacityTPS float64 `yaml:"capacity_tps" json:"capacity_tps"`
	PricePer1K  float64 `yaml:"price_per_1k" json:"price_per_1k"`
}

type Alias struct {
	Primary  string   `yaml:"primary"`
	Fallback []string `yaml:"fallback"`
}

type RouterPolicy struct {
	SpillEnterPressure float64 `yaml:"spill_enter_pressure"`
	SpillExitPressure  float64 `yaml:"spill_exit_pressure"`
	EnterTicks         int     `yaml:"enter_ticks"`
	SpillStepUp        float64 `yaml:"spill_step_up"`
	SpillStepDown      float64 `yaml:"spill_step_down"`
	SpillMax           float64 `yaml:"spill_max"`
	RemoteMaxPressure  float64 `yaml:"remote_max_pressure"`
	StaleAfterS        float64 `yaml:"stale_after_s"`
	StaticAfterS       float64 `yaml:"static_after_s"`
	WRTT               float64 `yaml:"w_rtt"`
	WPayloadPerKB      float64 `yaml:"w_payload_per_kb"`
	WInflight          float64 `yaml:"w_inflight"`
	WErr               float64 `yaml:"w_err"`
	BatchMinHeadroom   float64 `yaml:"batch_min_headroom"`
	AffinityMaxPress   float64 `yaml:"affinity_max_pressure"`
}

type Catalog struct {
	Regions map[string]Region `yaml:"regions"`
	Pools   []Pool            `yaml:"pools"`
	Aliases map[string]Alias  `yaml:"aliases"`
	Router  RouterPolicy      `yaml:"router"`
}

func (c *Catalog) PoolsForModel(model string) []Pool {
	var out []Pool
	for _, p := range c.Pools {
		if p.Model == model {
			out = append(out, p)
		}
	}
	return out
}

func (c *Catalog) Pool(name string) (Pool, bool) {
	for _, p := range c.Pools {
		if p.Name == name {
			return p, true
		}
	}
	return Pool{}, false
}

func (c *Catalog) Models() []string {
	seen := map[string]bool{}
	var out []string
	for _, p := range c.Pools {
		if !seen[p.Model] {
			seen[p.Model] = true
			out = append(out, p.Model)
		}
	}
	for a := range c.Aliases {
		out = append(out, a)
	}
	sort.Strings(out)
	return out
}

func (c *Catalog) RTT(from, to string) float64 {
	if r, ok := c.Regions[from]; ok {
		if v, ok := r.RTTms[to]; ok {
			return v
		}
	}
	return 10
}

// RegionsByDistance returns all regions ordered by RTT from the given site.
func (c *Catalog) RegionsByDistance(from string) []string {
	var out []string
	for r := range c.Regions {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		di, dj := c.RTT(from, out[i]), c.RTT(from, out[j])
		if di == dj {
			return out[i] < out[j]
		}
		return di < dj
	})
	return out
}

type Key struct {
	Key           string   `yaml:"key" json:"-"`
	Name          string   `yaml:"name" json:"name"`
	RPM           int64    `yaml:"rpm" json:"rpm"`
	TPM           int64    `yaml:"tpm" json:"tpm"`
	BudgetUSD     float64  `yaml:"budget_usd" json:"budget_usd"`
	Models        []string `yaml:"models" json:"models"`
	AliasFallback bool     `yaml:"alias_fallback" json:"alias_fallback"`
	Priority      string   `yaml:"priority" json:"priority"`
}

func (k Key) Allows(model string) bool {
	for _, m := range k.Models {
		if m == "*" || m == model {
			return true
		}
	}
	return false
}

type KeyFile struct {
	Keys []Key `yaml:"keys"`
}

func LoadYAML(path string, v any) {
	b, err := os.ReadFile(path)
	if err != nil {
		log.Fatalf("read %s: %v", path, err)
	}
	if err := yaml.Unmarshal(b, v); err != nil {
		log.Fatalf("parse %s: %v", path, err)
	}
}

func LoadCatalog() *Catalog {
	var c Catalog
	LoadYAML(Env("CATALOG", "/config/catalog.yaml"), &c)
	return &c
}

func LoadKeys() []Key {
	var k KeyFile
	LoadYAML(Env("KEYS", "/config/keys.yaml"), &k)
	return k.Keys
}

// PoolState is what a capacity collector publishes for each pool (NATS KV bucket "pools").
type PoolState struct {
	Pool        string  `json:"pool"`
	Model       string  `json:"model"`
	Region      string  `json:"region"`
	Zone        string  `json:"zone"`
	Engine      string  `json:"engine"`
	Ready       bool    `json:"ready"`
	CapacityTPS float64 `json:"capacity_tps"`
	Pressure    float64 `json:"pressure"`
	Running     float64 `json:"running"`
	MaxSeqs     float64 `json:"max_seqs"`
	Waiting     float64 `json:"waiting"`
	KVUtil      float64 `json:"kv_util"`
	TTFTp90     float64 `json:"ttft_p90_s"`
	ErrRate     float64 `json:"err_rate"`
	Chaos       string  `json:"chaos"`
	UpdatedAt   int64   `json:"updated_at_ms"`
}

func (s PoolState) AgeSeconds(now time.Time) float64 {
	return float64(now.UnixMilli()-s.UpdatedAt) / 1000
}

// QuotaReport is broadcast by every gateway once a second on subject "quota.usage".
type QuotaReport struct {
	Gateway string                `json:"gateway"`
	TS      int64                 `json:"ts_ms"`
	Keys    map[string]QuotaUsage `json:"keys"`
}

type QuotaUsage struct {
	Req      int64   `json:"req"`
	Tok      int64   `json:"tok"`
	Spend    float64 `json:"spend"`
	Rejected int64   `json:"rejected"`
}

// ReqEvent is published by gateways for every finished or rejected request ("events.req").
type ReqEvent struct {
	TS         int64   `json:"ts_ms"`
	Gateway    string  `json:"gateway"`
	Region     string  `json:"region"`
	Zone       string  `json:"zone"`
	Key        string  `json:"key"`
	Model      string  `json:"model"`
	Pool       string  `json:"pool"`
	PoolRegion string  `json:"pool_region"`
	Decision   string  `json:"decision"`
	Status     int     `json:"status"`
	TTFTms     int64   `json:"ttft_ms"`
	DurMs      int64   `json:"dur_ms"`
	Tokens     int64   `json:"tokens"`
	Cost       float64 `json:"cost"`
	Attempts   int     `json:"attempts"`
	Error      string  `json:"error,omitempty"`
}

func Env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func EnvInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func EnvFloat(k string, def float64) float64 {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			return n
		}
	}
	return def
}

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// OpenAIError writes an OpenAI-compatible error body.
func OpenAIError(w http.ResponseWriter, status int, typ, code, msg string) {
	WriteJSON(w, status, map[string]any{"error": map[string]any{"message": msg, "type": typ, "code": code}})
}

func Must(err error, what string) {
	if err != nil {
		log.Fatalf("%s: %v", what, fmt.Sprint(err))
	}
}
