# Response Cost Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every OpenAI Chat / Responses reply from Magpie carries the cost of that request in `usage.cost` / `usage.cost_details`, and non-streaming replies also in `X-Magpie-Cost`.

**Architecture:** A per-request cost accumulator rides on the request context, filled at the single point where every attempt's `usage.Record` is appended (`internal/gateway/lan.go` → `tapUsage`, beside the relay tap, same pattern). Pricing reuses `usage.Record.CostAt(price)` with the same price lookup the Usage page and `budget` use. The reply writers read the accumulator when they write `usage`.

**Tech Stack:** Go (module in `go.mod`), the repo's own test runner (`make test`, see `CLAUDE.md`/`AGENTS.md`).

**Spec:** `docs/response-cost-design.md`

## Global Constraints

- Read `AGENTS.md`, `CLAUDE.md` and `LESSONS.md` in this repo first; their rules win over this plan's style.
- Fields are additive only; key names exactly `cost`, `cost_details`, `priced`, `currency` (`"USD"`), `source` (`"estimate"`), `attempts[]` with `model`, `cost`, `priced`, `outcome` (`"ok"` | `"failed"`).
- Unpriced anywhere → `cost: null`, `priced: false`. Never `0` for unknown.
- Header `X-Magpie-Cost`: decimal string, non-streaming only, omitted when unpriced.
- Streaming adds cost only to the chunk that already carries `usage` (client asked `include_usage`, or Responses `response.completed`).
- Setting `response_cost`, default on; off → byte-identical to upstream output.
- Cost value rounded to 6 decimals as a JSON number.
- Branch `feat/response-cost` off `main`; commits authored `husseinzaher`, no Claude author or co-author trailer (owner's rule).

## Review Focus

- A routed request that fails over: `cost` is the sum, `attempts` has both, the failed one `outcome: "failed"`. Pinned in Task 1 and Task 3.
- One attempt priced, one unpriced: `cost: null`, the priced attempt still shows its amount. Pinned in Task 1.
- The final stream chunk is written before the attempt's record is appended (ordering): the chunk must still carry the cost. Pinned in Task 3.
- A request with no attempt recorded at all (upstream error before any usage): no `cost` field added, no panic. Pinned in Task 2.
- Concurrent requests never see each other's cost (accumulator is per request context, mutex-guarded). Pinned in Task 1.

---

### Task 1: Cost accumulator

**Files:**
- Create: `internal/gateway/response_cost.go`, `internal/gateway/response_cost_test.go`
- Modify: `internal/gateway/lan.go` (call `tapCost(r, rec)` next to `tapUsage(r, rec)`)

**Interfaces:**
- Produces:
  - `type costTapKey struct{}`; `type costTap struct { mu sync.Mutex; recs []usage.Record }`
  - `func withCostTap(ctx context.Context) (context.Context, *costTap)`
  - `func tapCost(r *http.Request, rec usage.Record)` — no-op without a tap.
  - `type ResponseCost struct { Cost *float64; Priced bool; Attempts []AttemptCost }`, `type AttemptCost struct { Model string; Cost *float64; Priced bool; Outcome string }`
  - `func (t *costTap) Total(price func(usage.Record) (catalog.Price, bool)) (ResponseCost, bool)` — false when no records.
  - `func (c ResponseCost) JSON() map[string]any` — the `cost` + `cost_details` pair per Global Constraints.
  - `func recordPrice(rec usage.Record) (catalog.Price, bool)` — the same lookup `budget` uses (find it from `budget.go:116` callers; do not write a new one).

- [ ] **Step 1: Failing tests:** `TestCostSingleAttempt`, `TestCostFailoverSums` (two records, first `Failed`/error → outcome `failed`), `TestCostUnpricedMakesNull`, `TestCostNoRecords` (`ok == false`), `TestCostTapIsolated` (two contexts, parallel `tapCost`, `-race`), `TestCostRoundsSixDecimals`.
- [ ] **Step 2: Run** `go test -race ./internal/gateway -run TestCost`. Expected: FAIL (undefined).
- [ ] **Step 3: Implement**; wire `tapCost` in `lan.go`.
- [ ] **Step 4: Run** the same. Expected: PASS.
- [ ] **Step 5: Commit** `feat(gateway): per-request cost accumulator`.

### Task 2: Setting and non-streaming replies

**Files:**
- Modify: `internal/settings/settings.go` (`ResponseCost bool`, default true, JSON `response_cost`), the Chat and Responses non-streaming reply writers in `internal/gateway/` (locate where `reply["usage"]` is written, as `null_usage.go:119` does for Messages), the handler entry that starts a request (call `withCostTap`).
- Test: `internal/gateway/response_cost_reply_test.go`

**Interfaces:**
- Consumes: Task 1's `withCostTap`, `Total`, `JSON`.
- Produces: `func addCost(reply map[string]any, tap *costTap, w http.ResponseWriter)` — merges into `reply["usage"]`, sets `X-Magpie-Cost` before headers are written.

- [ ] **Step 1: Failing tests** (fake upstream, existing gateway test helpers): `TestChatReplyCarriesCost` (`usage.cost == 0.004218`, header `"0.004218"`), `TestResponsesReplyCarriesCost`, `TestReplyUnpricedNullNoHeader`, `TestReplyNoAttemptNoField`, `TestReplySettingOffUnchanged` (bytes equal to a run without the feature).
- [ ] **Step 2: Run** `go test ./internal/gateway -run 'Reply.*Cost|ReplySettingOff'`. Expected: FAIL.
- [ ] **Step 3: Implement.** If the record is appended only after the reply is written, move the write of `usage` after the append or compute from the attempt's own usage before writing — whichever the code allows without changing other output; say which in the commit.
- [ ] **Step 4: Run** the same. Expected: PASS.
- [ ] **Step 5: Commit** `feat(gateway): cost in non-streaming replies`.

### Task 3: Streaming final chunk

**Files:**
- Modify: the Chat stream writer (`chat_delta.go` / `whole_stream.go:100`) and the Responses `response.completed` writer (`whole_stream.go:369`).
- Test: `internal/gateway/response_cost_stream_test.go`

**Interfaces:**
- Consumes: Task 1, Task 2's setting.

- [ ] **Step 1: Failing tests:** `TestStreamUsageChunkCarriesCost` (with `include_usage`), `TestStreamWithoutIncludeUsageUnchanged`, `TestResponsesCompletedCarriesCost`, `TestStreamFailoverCostSummed`, `TestStreamCostWhenRecordAppendedAfterChunk` (ordering).
- [ ] **Step 2: Run** `go test ./internal/gateway -run 'Stream.*Cost|ResponsesCompleted'`. Expected: FAIL.
- [ ] **Step 3: Implement**: hold the usage-bearing chunk until the attempt's record is tapped (it is the last chunk, so holding it delays nothing visible).
- [ ] **Step 4: Run** the same, then `make test`. Expected: PASS, no new failures.
- [ ] **Step 5: Commit** `feat(gateway): cost in the final stream usage chunk`.

### Task 4: Docs and image

**Files:**
- Modify: `docs/reference.md` (the response fields and header, next to the usage section).
- Create: `.github/workflows/fork-image.yml` only if upstream's image workflow cannot be reused to push `ghcr.io/husseinzaher/magpie`.

- [ ] **Step 1:** Document fields, header, setting, and that cost is Magpie's estimate.
- [ ] **Step 2:** Build the image locally with the repo's `Dockerfile`; run it, send one request with a priced model, confirm `usage.cost`.
- [ ] **Step 3: Commit** `docs: response cost`; push the branch and open a PR in `husseinzaher/magpie` (never upstream without the owner's say).

## Follow-ups outside this plan

- Tajeer AI: Magpie adapter reads `usage.cost` → `providerCostUsd`; pin the fork image (tag + digest) in `docker-compose.yml`.
- Upstream PR to yetone/magpie#11543.

## Self-review

Spec coverage: non-streaming (T2), streaming (T3), header (T2), null-not-zero (T1/T2), failover sum (T1/T3), setting (T2), same pricing as Usage page (T1 `recordPrice`), docs (T4). Names `costTap`, `ResponseCost`, `addCost` consistent across tasks.
