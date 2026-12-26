# Cost in every response — design (fork for Tajeer AI)

Status: draft for approval (2026-12-26). Nothing is built. Fork: `husseinzaher/magpie`, upstream `yetone/magpie`.
Upstream request for the same thing: yetone/magpie#11543 (open).

## Intent

Tajeer AI calls Magpie for every assistant answer and bills the workspace from the cost the upstream reports
(`priceRequest` reconciles to `providerCostUsd`). Magpie returns tokens only, so routed answers (`group/…`,
`auto/…`) are billed at Tajeer's ceiling card and marked "estimated". Magpie already knows the cost of each
attempt (it lists it in `GET /v1/magpie/usage/requests`), but reading that endpoint per answer is slow
(#9547, ~1.5 CPU-s a call) and hard to tie to one response. Goal: return, on the response itself, the cost
Magpie computed for **that** request, including every internal attempt of a routed request.

## Goals

- Non-streaming OpenAI Chat / Responses: `usage.cost` (USD number) and `usage.cost_details`.
- Streaming: the same fields in the final usage chunk (when `stream_options.include_usage` is set, or always
  for Responses' `response.completed`).
- A header `X-Magpie-Cost` (USD, decimal string) on non-streaming responses, for clients that do not parse usage.
- Unknown price: `cost` is `null` and `cost_details.priced: false` — never `0`.

## Non-goals / anti-goals

- No new pricing logic: reuse the same price lookup the Usage page uses (`usage.go` →
  `Price.In(t).CostSplit(...)`), so the response and the Usage page always agree.
- No change to Anthropic Messages / Gemini response shapes in this first cut (Tajeer uses the OpenAI dialect);
  extending them is a follow-up.
- Not a billing authority for vendor invoices: it is Magpie's estimate at its configured prices, as the reference
  doc already says; `cost_details.source` says `"estimate"`.
- Anti-goal: anything that breaks a strict OpenAI client. The fields are additive; OpenRouter already ships
  `usage.cost`, so clients tolerate it.

## Approaches

1. **Fields in `usage` + header (chosen).** Same shape OpenRouter uses, so Tajeer's existing reader of
   `usage.cost` (already used for OpenRouter) works with no new parser. Works for streaming via the final chunk.
2. Header only (`X-Magpie-Cost`). Cannot work for streaming: headers are sent before the cost exists.
3. Look up `/v1/magpie/usage/requests` by route id after the answer. No Magpie change, but slow (#9547),
   racy, and needs a second key scope.

## Design

Response shape (non-streaming and final stream chunk):

```json
"usage": {
  "prompt_tokens": 1200, "completion_tokens": 340, "total_tokens": 1540,
  "cost": 0.004218,
  "cost_details": {
    "priced": true, "currency": "USD", "source": "estimate",
    "attempts": [
      {"model": "anthropic/claude-x", "cost": 0.000400, "priced": true, "outcome": "failed"},
      {"model": "openai/gpt-y",      "cost": 0.003818, "priced": true, "outcome": "ok"}
    ]
  }
}
```

- `cost` = sum of all attempts of this request (a routed request that failed over pays for both). If any
  attempt is unpriced, `cost` is `null`, `priced: false`, and the priced attempts still carry their amounts.
- Computation: at the point the gateway records each attempt into usage (the same record `usage.go:622`
  prices), also accumulate it on the request's context; the response writer (`internal/gateway/chat.go`
  and the Responses writer) reads the accumulator when it writes `usage`. One price function, two readers.
- Streaming: the gateway already asks upstreams for `include_usage` (`chat.go:1015`); the final chunk it
  forwards gets the cost added after the last attempt is recorded. If the client did not ask for usage, nothing
  is added (unchanged behaviour).
- Opt-out: setting `response_cost` (default on) in Magpie settings, so the fork can match upstream exactly.
- Precision: 6+ decimals, plain JSON number; header as a decimal string.

## Tajeer AI side (separate change in tajeerai_workspace, after this lands)

The Magpie adapter reads `usage.cost` into `providerCostUsd` the way the OpenRouter adapter does; `priced:false`
keeps today's ceiling-card estimate path. Pin the fork's image in `docker-compose.yml` (tag + digest).

## Tests

Go unit tests: single attempt priced; failover sums attempts; unpriced → `null`; streaming final chunk carries
cost only with `include_usage`; header present on non-streaming; setting off → upstream-identical output.
Plus `make test` as the repo's CLAUDE.md requires.

## Left to the builder

Exact accumulator type and where it rides on the context; Responses-API event name details; cache-token
splitting in `cost_details` (optional).

## Open points

1. Publish the fork's image to GHCR under `husseinzaher/magpie` and pin it in production? (assumed yes)
2. Also open a PR upstream to #11543 so the fork can be dropped later? (recommended)
