package gateway

import (
	"context"
	"math"
	"net/http"
	"sync"

	"github.com/yetone/magpie/internal/usage"
)

// costTap collects the usage records of one request's attempts, so the
// reply can carry what the request cost. It is the same tap pattern as
// relayTap: lan.go hands every record to tapCost right before it is
// appended to the log.
type costTapKey struct{}

type costTap struct {
	mu   sync.Mutex
	recs []usage.Record
	// tapped is closed, and replaced, at each record: a stream's usage
	// line waits on it (costStream)
	tapped chan struct{}
}

// next is closed when the tap's next record comes.
func (t *costTap) next() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tapped == nil {
		t.tapped = make(chan struct{})
	}
	return t.tapped
}

// withCostTap returns ctx carrying a new tap, and the tap.
func withCostTap(ctx context.Context) (context.Context, *costTap) {
	t := &costTap{}
	return context.WithValue(ctx, costTapKey{}, t), t
}

// tapCost records rec on r's tap; a request without one is not asked for
// its cost, and this does nothing.
func tapCost(r *http.Request, rec usage.Record) { tapCostCtx(r.Context(), rec) }

// tapCostCtx is tapCost where only the request's context is at hand: the
// web search rows (search_native.go, search_api.go), which are appended
// beside the attempt's own and are part of what the request cost.
func tapCostCtx(ctx context.Context, rec usage.Record) {
	if t, _ := ctx.Value(costTapKey{}).(*costTap); t != nil {
		t.mu.Lock()
		t.recs = append(t.recs, rec)
		if t.tapped != nil {
			close(t.tapped)
			t.tapped = nil
		}
		t.mu.Unlock()
	}
}

// ResponseCost is what a request cost, over every attempt it took.
// Cost is nil when any attempt has no known price: unknown is never 0.
type ResponseCost struct {
	Cost     *float64
	Priced   bool
	Attempts []AttemptCost
}

// AttemptCost is one attempt's share.
type AttemptCost struct {
	Model   string
	Cost    *float64
	Priced  bool
	Outcome string // "ok" or "failed"
}

// recordCoster is the lookup the budget prices a record by
// (usage.NewCoster), read once: its cost in USD, false where unpriced.
func recordCoster() func(usage.Record) (float64, bool) { return usage.NewCoster() }

func round6(v float64) float64 { return math.Round(v*1e6) / 1e6 }

// Total sums the attempts' cost by cost, which is recordCoster() outside
// tests. It is false when no attempt was recorded.
func (t *costTap) Total(cost func(usage.Record) (float64, bool)) (ResponseCost, bool) {
	t.mu.Lock()
	recs := append([]usage.Record(nil), t.recs...)
	t.mu.Unlock()
	if len(recs) == 0 {
		return ResponseCost{}, false
	}
	out := ResponseCost{Priced: true}
	sum := 0.0
	for _, r := range recs {
		a := AttemptCost{Model: r.Model, Outcome: "ok"}
		if r.Failed() {
			a.Outcome = "failed"
		}
		if c, ok := cost(r); ok {
			c = round6(c)
			a.Cost, a.Priced = &c, true
			sum += c
		} else {
			out.Priced = false
		}
		out.Attempts = append(out.Attempts, a)
	}
	if out.Priced {
		s := round6(sum)
		out.Cost = &s
	}
	return out, true
}

// JSON is the cost and cost_details pair a usage object carries.
func (c ResponseCost) JSON() map[string]any {
	atts := make([]any, 0, len(c.Attempts))
	for _, a := range c.Attempts {
		var cost any
		if a.Cost != nil {
			cost = *a.Cost
		}
		atts = append(atts, map[string]any{
			"model": a.Model, "cost": cost, "priced": a.Priced, "outcome": a.Outcome,
		})
	}
	var cost any
	if c.Cost != nil {
		cost = *c.Cost
	}
	return map[string]any{
		"cost": cost,
		"cost_details": map[string]any{
			"priced": c.Priced, "currency": "USD", "source": "estimate", "attempts": atts,
		},
	}
}
