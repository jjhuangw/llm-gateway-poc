# LLM Gateway POC

用一台有 Docker（或 Kubernetes）的機器，示範〈LLM Gateway POC 架構計畫〉（`docs/architecture-plan.html`，用瀏覽器開啟）的核心機制是否可行。GPU 全部是模擬的：每個 pool 是一個 `mockllm` 行程，有固定的 decode slot、排隊、KV cache 用量，以及真正的 SSE 串流。

## 這個 POC 證明什麼

| 設計主張 | 怎麼示範 |
|---|---|
| 單一 endpoint | 所有 client 只打 `http://localhost:8080/v1`（OpenAI 相容），依 `X-Client-Site` 進入最近地區 |
| 本地優先、塞車才跨區溢流 | 「台中爆量」情境：台中 H200 排隊後，溢流比例逐步上升，請求轉到新竹 |
| 依 GPU 餘裕選 pool | 每個 pool 的壓力由 collector 每秒寫進 NATS KV，gateway 依絕對餘裕（壓力 × 容量）、RTT、in-flight 評分 |
| 模型等價群組、alias 降級 | B300（deepseek）和 H200（llama）不互相溢流；只有用 `chat-large` alias 且 key 允許時才降級 |
| TPM／RPM／Budget 跨區一致 | 「配額」情境：team-b（RPM 60）從新竹和台中同時打，全域合計仍守在 60；「預算」情境：team-c 花到 $0.02 被擋 |
| 配額不在 hot path 上跨區呼叫 | 每個 gateway 本地計數，每秒在 NATS 廣播一次用量 |
| HA：降級而不中斷 | pool 故障、gateway 被殺、整個地區 gateway 停機、NATS 停機，新請求都能繼續服務 |
| 第一個 token 前才換 pool | pool 回 503 時 gateway 自動改送備援 pool；串流途中掛掉則送 error event，由 client 重試 |
| Gemini 協定轉譯 | client 用 OpenAI 格式呼叫 `gemini-2.5-pro`，gateway 轉成 Gemini API（代替 LiteLLM adapter） |

## 架構

```
client ──▶ gslb :8080（代替 k8gb：選最近且健康的地區）
             ├─▶ gw-hsinchu-fz1 / fz2 ─┐
             ├─▶ gw-taichung-fz1 / fz2 ─┼─▶ pool-hsinchu-h200-fz1/fz2   (vllm 模擬, 8 slots)
             └─▶ gw-kaohsiung-fz1 / fz2 ┘   pool-taichung-h200-fz1/fz2  (vllm 模擬, 8 slots)
                     ▲  ▲                     pool-hsinchu-b300           (dynamo 模擬, 24 slots)
   容量 KV（pools）  │  │ 配額廣播（quota.usage）pool-kaohsiung-gemini      (Gemini API 模擬, 併發 6)
                  NATS JetStream ◀── collector-hsinchu / taichung / kaohsiung（每秒抓 /metrics）
console :3000（儀表板與故障按鈕）   loadgen :9000（模擬 client 與情境）
```

| 元件 | 對應正式架構 | 說明 |
|---|---|---|
| `gslb` | k8gb | 正式環境是 DNS，不在資料路徑上；POC 為了單機示範改成 proxy |
| `gateway` | Envoy AI Gateway + ext_authz + ext_proc | 驗證、配額、Global Router、串流 proxy、Gemini 轉譯都在一個 Go 行程 |
| `mockllm` | InferencePool + EPP／Dynamo／地端 Gemini | 一個行程代表整個 pool，不模擬 pool 內的 pod 排程 |
| `collector` | capacity collector | 正式環境讀 EPP 的 pool 匯總指標 |
| NATS JetStream | NATS JetStream（3 站點 R3） | POC 只有 1 個節點 |
| 配額廣播 | Gubernator 或自寫廣播 | POC 是每秒廣播 60 秒視窗的總量 |
| `config/keys.yaml` | LiteLLM virtual key 表 | POC 用明文 key |
| 預算 | OpenMeter ledger | POC 存在記憶體，重啟會歸零 |

## 用 Docker Compose 執行（建議）

需求：Docker 與 Docker Compose v2，約 1 GB 記憶體。

```bash
docker build -t llmgw-poc:dev .
docker compose up -d
```

打開控制台：http://localhost:3000

依序按上方的情境按鈕：

1. **基準負載**：各區 client 都在本區服務；高雄沒有 llama pool，就近送台中。
2. **台中爆量 → 溢流**：台中多 20 個併發。看台中 pool 的排隊和「llama 溢流比例」上升，路由表中出現紅色的跨區格子；台中恢復後溢流比例慢慢降回 0。
3. **配額：team-b 兩區同打**：team-b 的 RPM 上限 60，從新竹和台中各每秒 2 個請求。配額卡的 RPM 會停在 60 附近，其餘回 429，而不是每個 gateway 各放行 60。
4. **預算耗盡：team-c**：預算 $0.02，花完後全部回 429 `insufficient_quota`。
5. **Alias 降級：B300 滿載**：40 個併發打 `chat-large`，B300 排隊後，決策出現 `alias-fallback:*`，改由 llama pool 服務。

在任何情境下都可以按 pool 的「故障／變慢／恢復」或 gateway 的「停機／恢復」。也可以真的殺掉容器：

```bash
docker stop -t 0 llmgw-poc-gw-taichung-fz1-1
```

```bash
docker start llmgw-poc-gw-taichung-fz1-1
```

```bash
docker stop -t 0 llmgw-poc-nats-1
```

```bash
docker start llmgw-poc-nats-1
```

關閉：

```bash
docker compose down
```

## 用 Kubernetes 執行

同一套元件在單一 namespace 裡，地區和 zone 用 label 模擬，每個 zone 的 gateway 有 2 個 replica。

```bash
docker build -t llmgw-poc:dev .
```

把 image 載入叢集（依你的環境擇一）：

```bash
kind load docker-image llmgw-poc:dev
```

```bash
minikube image load llmgw-poc:dev
```

Docker Desktop 內建的 Kubernetes 直接共用本機 image，不需要載入。

```bash
kubectl apply -f k8s/llmgw-poc.yaml
```

```bash
kubectl -n llmgw-poc rollout status deploy --timeout=120s
```

```bash
kubectl -n llmgw-poc port-forward svc/console 3000:3000
```

```bash
kubectl -n llmgw-poc port-forward svc/gslb 8080:8080
```

Service 也開了 NodePort（gslb 30080、console 30300）。在 Kubernetes 上可以這樣製造故障：

```bash
kubectl -n llmgw-poc delete pod -l app=gw-taichung-fz1 --wait=false
```

```bash
kubectl -n llmgw-poc scale deploy gw-taichung-fz1 gw-taichung-fz2 --replicas=0
```

```bash
kubectl -n llmgw-poc scale deploy nats --replicas=0
```

修改 `config/*.yaml` 後執行 `python3 k8s/generate.py` 重新產生 manifest。

```bash
kubectl delete namespace llmgw-poc
```

## 直接呼叫 API

```bash
curl -sN http://localhost:8080/v1/chat/completions \
  -H 'Authorization: Bearer sk-team-a' \
  -H 'X-Client-Site: taichung' \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama-3.3-70b-instruct","stream":true,"max_tokens":40,"messages":[{"role":"user","content":"hello"}]}' -D -
```

回應 header 會說明這個請求怎麼被處理：

| Header | 意義 |
|---|---|
| `X-Entry-Gateway` | GSLB 選到的入口 gateway |
| `X-Llmgw-Pool` | 實際服務的 pool |
| `X-Llmgw-Decision` | 決策原因：`local`、`spill-p2c`、`affinity`、`no-local-p2c`、`alias-fallback:*`、`retry-before-first-byte`、`stale-static-*` 等 |
| `X-Ratelimit-Remaining-Requests/Tokens` | 全域視角的剩餘配額 |

其他端點：`GET /v1/models`；每個 gateway 的 `GET /debug/router`（溢流比例與容量快照）；`GET http://localhost:8080/gslb/status`；`GET http://localhost:9000/stats`（client 端統計）。

Virtual key：

| Key | 用途 |
|---|---|
| `sk-team-a` | 一般用途，額度很大，允許 alias 降級 |
| `sk-team-b` | RPM 60，用來示範跨區配額 |
| `sk-team-c` | 預算 $0.02，用來示範預算耗盡 |
| `sk-batch` | priority 為 batch，只會用 headroom 超過 30% 的 pool |

## 可以調整的地方

- `config/catalog.yaml`：pool、價格、地區 RTT、alias、路由參數（溢流閾值、步進、權重）。
- `docker-compose.yaml` 中各 pool 的 `MAX_SEQS`（slot 數）、`TPS_PER_SEQ`（每個請求每秒 token 數）、`QUEUE_LIMIT`。
- `cmd/loadgen/main.go` 中的情境定義。

## 已驗證的結果

以下是在測試環境用 Docker Compose 實跑的結果（控制台畫面見 `console-screenshot.png`）：

| 測試 | 結果 |
|---|---|
| 基準負載 | 本區請求全部走 `local`；高雄的 llama 請求送台中 |
| 台中爆量 | 2 秒內台中 gateway 的溢流比例開始上升，最高 85%；約三成請求跨區送到新竹，client 0 錯誤 |
| 跨區配額（RPM 60） | 兩區、4 個 gateway 合計在 60 秒視窗內維持在 57–64，其餘 429。少量超量（約 5% 以內）來自每秒一次的廣播延遲，和設計預期一致；不同步的話每個 gateway 各放行 60 |
| 預算 $0.02 | 花到 $0.0198 後全部回 `insufficient_quota` |
| Alias 降級 | B300 排隊後出現 `alias-fallback:*`，llama pool 接手，client 0 錯誤 |
| pool 故障 | 新請求立即改送同區另一個 zone；只有該 pool 上進行中的串流中斷 |
| 殺掉一個 gateway | client 0 個 5xx（2 次 SDK 重試成功）；只有該 gateway 上進行中的串流中斷 |
| NATS 停機 50 秒 | client 0 錯誤：前 30 秒用最後的容量快照路由，之後改用 `stale-static-local`；期間配額只看本地計數。NATS 恢復後 gateway 的 KV watcher 約 10–20 秒重新接上，回到正常路由 |
| Kubernetes manifest | 只做了結構檢查（19 個 Deployment、16 個 Service，selector 與 label 一致）；測試環境無法執行 kind，尚未在真實叢集上跑過 |

## 與正式架構的差異

- Gateway 是自寫的 Go 程式，不是 Envoy AI Gateway；目的是驗證機制，不是效能。
- GSLB 模擬器在資料路徑上；k8gb 是 DNS，切換速度取決於 TTL（設計是 30 秒）。
- 一個 mockllm 代表整個 pool，沒有模擬 EPP 在 pool 內挑 pod。
- 配額廣播的是視窗總量；沒有實作網路分區時的保守模式和 `strict` key。
- 預算存在記憶體；Gemini 的容量直接讀 mock 指標，正式環境要改用 gateway 的被動訊號（adaptive concurrency）。
- NATS 只有單節點。

## 附錄：AI 趨勢週報

`ai-trends/` 是獨立的小工具：每天自動抓取模型更新、AI 與 SDLC 變化等消息，整理成 HTML 並部署到 GitHub Pages。說明見 [`ai-trends/README.md`](ai-trends/README.md)。
