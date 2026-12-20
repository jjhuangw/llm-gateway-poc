# AI 趨勢週報（自動更新）

定期抓取最新的 AI 消息，整理成一個可篩選、可搜尋的靜態 HTML 頁面，涵蓋：

| 分類 | 內容 | 主要來源 |
|---|---|---|
| 🧠 模型發布與更新 | 新模型、API／SDK 更新、推論引擎版本 | OpenAI、Google DeepMind、Google AI、Hugging Face、Anthropic SDK、vLLM、Ollama Releases |
| 🛠️ AI 與 SDLC / 開發工具 | AI 對需求、開發、測試、code review、部署的影響；AI coding 工具 | GitHub Blog／Changelog、Martin Fowler、InfoQ、Pragmatic Engineer、Claude Code／Codex／Gemini CLI Releases |
| 🤖 Agent 與應用框架 | Agent、MCP、RAG、框架 | Simon Willison、Latent Space、LangChain |
| 📄 研究論文 | LLM 與軟體工程研究 | arXiv cs.SE（LLM 相關）、cs.CL |
| 🏢 產業與政策 | 產業、法規、算力 | Hacker News（高分 AI 文章）、iThome、AWS ML、NVIDIA |

來源清單在 [`sources.json`](sources.json)，可以自由增刪（任何 RSS／Atom 網址都可以，GitHub 專案可用 `https://github.com/<owner>/<repo>/releases.atom`）。

## 運作方式

```
GitHub Actions（每天 08:23、18:23 台北時間）
  └─ fetch_trends.py
       ├─ 並行抓取 sources.json 中的 RSS/Atom（單一來源失敗不影響其他）
       ├─ 綜合性來源用 AI 關鍵字過濾，再依關鍵字分到 5 個分類
       ├─ 與 data/items.json 合併、去重（保留 60 天）
       ├─ （選用）Claude 產生繁中摘要、重要度 1~5、「本期重點」
       └─ 輸出 site/index.html（顯示最近 21 天）
  └─ commit data/ 與 site/ 回 repo，並部署到 GitHub Pages
```

- **只用 Python 標準函式庫**，不設定任何金鑰也能跑：頁面會顯示原文摘要，「本期重點」改為各分類最新 3 則。
- **設定 `ANTHROPIC_API_KEY` 後**：每則新消息會有繁中摘要與重要度（★），頁面頂端有 Claude 依最近 7 天整理的 4~6 個趨勢重點與對工程團隊的建議。只對「新抓到的消息」呼叫 Claude，舊資料會沿用已產生的摘要。
  - 預設模型 `claude-opus-5-5`、effort `low`；可用環境變數 `AI_TRENDS_MODEL`、`AI_TRENDS_EFFORT` 調整。
  - 已開啟 server-side refusal fallback（`fallbacks: "default"`），被拒絕的請求會自動改由其他模型處理。

## 啟用步驟

1. 把這個分支合併到 `main`（排程只會在預設分支上執行）。
2. Repo **Settings → Pages → Build and deployment → Source** 選 **GitHub Actions**。
3. （選用）Repo **Settings → Secrets and variables → Actions** 新增 `ANTHROPIC_API_KEY`。
4. 到 **Actions → AI Trends Digest → Run workflow** 手動跑第一次；之後每天自動更新。

頁面網址會是 `https://<owner>.github.io/<repo>/`。如果不想用 Pages，也可以直接開 repo 裡的 `ai-trends/site/index.html`。

## 本機執行

```bash
python3 ai-trends/fetch_trends.py --no-llm
```

```bash
pip install anthropic && ANTHROPIC_API_KEY=sk-... python3 ai-trends/fetch_trends.py
```

```bash
python3 ai-trends/fetch_trends.py --render-only --days 7
```

| 參數 | 說明 |
|---|---|
| `--no-llm` | 不呼叫 Claude |
| `--render-only` | 不抓取，只用 `data/items.json` 重新產生 HTML |
| `--days N` | 頁面顯示最近 N 天（預設 21） |
| `--sources / --data / --out` | 改用其他來源檔、資料檔、輸出路徑 |

## 調整

- **新增來源**：在 `sources.json` 加一筆 `{"name", "url", "category", "filter", "max_items"}`。`filter: true` 適用於非 AI 專門的來源（只留含 AI 關鍵字的文章）。
- **分類規則**：`fetch_trends.py` 中的 `CATEGORY_RULES`（關鍵字）；有 Claude 時以 Claude 的分類為準。
- **更新頻率**：`.github/workflows/ai-trends.yml` 的 `cron`（UTC 時間）。
