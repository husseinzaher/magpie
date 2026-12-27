package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/yetone/magpie/internal/usage"
)

func costReq(ctx context.Context) *http.Request {
	return httptest.NewRequest("POST", "/v1/chat/completions", nil).WithContext(ctx)
}

func fixedCost(m map[string]float64) func(usage.Record) (float64, bool) {
	return func(r usage.Record) (float64, bool) {
		c, ok := m[r.Model]
		return c, ok
	}
}

func TestCostSingleAttempt(t *testing.T) {
	ctx, tap := withCostTap(context.Background())
	tapCost(costReq(ctx), usage.Record{Model: "a", Input: 10})
	got, ok := tap.Total(fixedCost(map[string]float64{"a": 0.004218}))
	if !ok || !got.Priced || got.Cost == nil || *got.Cost != 0.004218 {
		t.Fatalf("got %+v ok=%v", got, ok)
	}
	if len(got.Attempts) != 1 || got.Attempts[0].Outcome != "ok" || got.Attempts[0].Model != "a" {
		t.Fatalf("attempts %+v", got.Attempts)
	}
	j := got.JSON()
	d := j["cost_details"].(map[string]any)
	if j["cost"].(float64) != 0.004218 || d["priced"] != true || d["currency"] != "USD" || d["source"] != "estimate" {
		t.Fatalf("json %+v", j)
	}
}

func TestCostFailoverSums(t *testing.T) {
	ctx, tap := withCostTap(context.Background())
	r := costReq(ctx)
	tapCost(r, usage.Record{Model: "a", Status: 500, Error: "boom", HandedOn: true})
	tapCost(r, usage.Record{Model: "b", Input: 5, Status: 200})
	got, ok := tap.Total(fixedCost(map[string]float64{"a": 0.001, "b": 0.002}))
	if !ok || got.Cost == nil || *got.Cost != 0.003 {
		t.Fatalf("got %+v", got)
	}
	if got.Attempts[0].Outcome != "failed" || got.Attempts[1].Outcome != "ok" {
		t.Fatalf("attempts %+v", got.Attempts)
	}
}

func TestCostUnpricedMakesNull(t *testing.T) {
	ctx, tap := withCostTap(context.Background())
	r := costReq(ctx)
	tapCost(r, usage.Record{Model: "a"})
	tapCost(r, usage.Record{Model: "x"})
	got, _ := tap.Total(fixedCost(map[string]float64{"a": 0.001}))
	if got.Cost != nil || got.Priced {
		t.Fatalf("got %+v", got)
	}
	j := got.JSON()
	if v, present := j["cost"]; !present || v != nil {
		t.Fatalf("cost must be present and null: %+v", j)
	}
	if j["cost_details"].(map[string]any)["priced"] != false {
		t.Fatalf("json %+v", j)
	}
}

func TestCostNoRecords(t *testing.T) {
	_, tap := withCostTap(context.Background())
	if _, ok := tap.Total(fixedCost(nil)); ok {
		t.Fatal("want false")
	}
	tapCost(costReq(context.Background()), usage.Record{Model: "a"}) // no tap: no-op
}

func TestCostTapIsolated(t *testing.T) {
	c1, t1 := withCostTap(context.Background())
	c2, t2 := withCostTap(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		go func() { defer wg.Done(); tapCost(costReq(c1), usage.Record{Model: "a"}) }()
		go func() { defer wg.Done(); tapCost(costReq(c2), usage.Record{Model: "b"}) }()
	}
	wg.Wait()
	if len(t1.recs) != 50 || len(t2.recs) != 50 {
		t.Fatalf("%d %d", len(t1.recs), len(t2.recs))
	}
	for _, r := range t1.recs {
		if r.Model != "a" {
			t.Fatal("leak")
		}
	}
}

func TestCostRoundsSixDecimals(t *testing.T) {
	ctx, tap := withCostTap(context.Background())
	tapCost(costReq(ctx), usage.Record{Model: "a"})
	got, _ := tap.Total(fixedCost(map[string]float64{"a": 0.12345678}))
	if got.Cost == nil || *got.Cost != 0.123457 {
		t.Fatalf("got %v", got.Cost)
	}
}

func TestCostWebSearchCounted(t *testing.T) {
	ctx, tap := withCostTap(context.Background())
	tapCost(costReq(ctx), usage.Record{Model: "a", Input: 10, Status: 200})
	tapCostCtx(ctx, usage.Record{Model: "search", Kind: "web_search", Source: usage.SourceSearch, Status: 200})
	got, ok := tap.Total(fixedCost(map[string]float64{"a": 0.002, "search": 0.005}))
	if !ok || got.Cost == nil || *got.Cost != 0.007 || len(got.Attempts) != 2 {
		t.Fatalf("got %+v", got)
	}
}
