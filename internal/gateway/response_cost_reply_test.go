package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/yetone/magpie/internal/provider"
	"github.com/yetone/magpie/internal/settings"
	"github.com/yetone/magpie/internal/usage"
)

const (
	costChatReply      = `{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"m1","choices":[{"index":0,"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":3,"total_tokens":15}}`
	costResponsesReply = `{"id":"resp_1","object":"response","created_at":1,"status":"completed","model":"m1","output":[{"type":"message","id":"msg_1","status":"completed","role":"assistant","content":[{"type":"output_text","text":"OK","annotations":[]}]}],"usage":{"input_tokens":12,"output_tokens":3,"total_tokens":15}}`
	costChatRequest    = `{"model":"fake/m1","messages":[{"role":"user","content":"Say just OK."}]}`
	costRespRequest    = `{"model":"fake/m1","input":"Say just OK."}`
)

// priceReplies prices every record by cost for the test, as recordCoster
// does by the catalog outside it.
func priceReplies(t *testing.T, cost func(usage.Record) (float64, bool)) {
	t.Helper()
	old := replyCoster
	replyCoster = func() func(usage.Record) (float64, bool) { return cost }
	t.Cleanup(func() { replyCoster = old })
}

func anyModelCosts(c float64) func(usage.Record) (float64, bool) {
	return func(usage.Record) (float64, bool) { return c, true }
}

func costPost(t *testing.T, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	New().Handler().ServeHTTP(rec, httptest.NewRequest("POST", path, strings.NewReader(body)))
	if rec.Code != 200 {
		t.Fatalf("gateway: %d %s", rec.Code, rec.Body)
	}
	return rec
}

func replyUsage(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var reply struct {
		Usage map[string]any `json:"usage"`
	}
	if err := json.Unmarshal(b, &reply); err != nil {
		t.Fatalf("reply %s: %v", b, err)
	}
	return reply.Usage
}

func TestChatReplyCarriesCost(t *testing.T) {
	setup(t, provider.Chat, &fake{ctype: "application/json", reply: costChatReply})
	priceReplies(t, anyModelCosts(0.004218))
	rec := costPost(t, "/v1/chat/completions", costChatRequest)
	u := replyUsage(t, rec.Body.Bytes())
	if u["cost"] != 0.004218 {
		t.Fatalf("usage %+v", u)
	}
	if u["prompt_tokens"] != float64(12) {
		t.Fatalf("token counts lost: %+v", u)
	}
	d, _ := u["cost_details"].(map[string]any)
	if d["priced"] != true || d["currency"] != "USD" || d["source"] != "estimate" {
		t.Fatalf("cost_details %+v", d)
	}
	atts, _ := d["attempts"].([]any)
	if len(atts) != 1 || atts[0].(map[string]any)["outcome"] != "ok" {
		t.Fatalf("attempts %+v", atts)
	}
	if got := rec.Header().Get("X-Magpie-Cost"); got != "0.004218" {
		t.Fatalf("X-Magpie-Cost %q", got)
	}
}

func TestResponsesReplyCarriesCost(t *testing.T) {
	setup(t, provider.Responses, &fake{ctype: "application/json", reply: costResponsesReply})
	priceReplies(t, anyModelCosts(0.004218))
	rec := costPost(t, "/v1/responses", costRespRequest)
	u := replyUsage(t, rec.Body.Bytes())
	if u["cost"] != 0.004218 || u["input_tokens"] != float64(12) {
		t.Fatalf("usage %+v", u)
	}
	if got := rec.Header().Get("X-Magpie-Cost"); got != "0.004218" {
		t.Fatalf("X-Magpie-Cost %q", got)
	}
}

func TestReplyUnpricedNullNoHeader(t *testing.T) {
	setup(t, provider.Chat, &fake{ctype: "application/json", reply: costChatReply})
	priceReplies(t, func(usage.Record) (float64, bool) { return 0, false })
	rec := costPost(t, "/v1/chat/completions", costChatRequest)
	u := replyUsage(t, rec.Body.Bytes())
	if v, ok := u["cost"]; !ok || v != nil {
		t.Fatalf("cost must be present and null: %+v", u)
	}
	if d, _ := u["cost_details"].(map[string]any); d["priced"] != false {
		t.Fatalf("cost_details %+v", d)
	}
	if _, ok := rec.Header()["X-Magpie-Cost"]; ok {
		t.Fatalf("header set on an unpriced reply: %q", rec.Header().Get("X-Magpie-Cost"))
	}
}

// a reply no attempt was recorded for is written as it came, byte for
// byte, with no header
func TestReplyNoAttemptNoField(t *testing.T) {
	_, tap := withCostTap(t.Context())
	priceReplies(t, anyModelCosts(1))
	rec := httptest.NewRecorder()
	cr := &costReply{ResponseWriter: rec, tap: tap}
	cr.Header().Set("Content-Type", "application/json")
	cr.WriteHeader(200)
	io.WriteString(cr, costChatReply)
	cr.end()
	if got := rec.Body.String(); got != costChatReply {
		t.Fatalf("changed:\n%s\nwant\n%s", got, costChatReply)
	}
	if _, ok := rec.Header()["X-Magpie-Cost"]; ok {
		t.Fatal("header set with no attempt")
	}
}

// an error reply is not a reply with usage: it goes as it came
func TestReplyErrorUnchangedCost(t *testing.T) {
	ctx, tap := withCostTap(t.Context())
	tapCost(costReq(ctx), usage.Record{Model: "m1", Status: 500, Error: "boom"})
	priceReplies(t, anyModelCosts(1))
	rec := httptest.NewRecorder()
	cr := &costReply{ResponseWriter: rec, tap: tap}
	cr.Header().Set("Content-Type", "application/json")
	cr.WriteHeader(500)
	body := `{"error":{"message":"boom"},"usage":{"prompt_tokens":1}}`
	io.WriteString(cr, body)
	cr.end()
	if rec.Code != 500 || rec.Body.String() != body || rec.Header().Get("X-Magpie-Cost") != "" {
		t.Fatalf("%d %s %v", rec.Code, rec.Body, rec.Header())
	}
}

// with the setting off the reply is the one magpie wrote before: and
// with it on, it differs only by the two fields added to usage
func TestReplySettingOffUnchanged(t *testing.T) {
	setup(t, provider.Chat, &fake{ctype: "application/json", reply: costChatReply})
	priceReplies(t, anyModelCosts(0.004218))
	costPost(t, "/v1/chat/completions", costChatRequest)

	st := settings.Load()
	off := false
	st.ResponseCost = &off
	if err := settings.Save(st); err != nil {
		t.Fatal(err)
	}
	if settings.Ref().ResponseCostOn() {
		t.Fatal("setting still on")
	}
	got := costPost(t, "/v1/chat/completions", costChatRequest)
	if bytes.Contains(got.Body.Bytes(), []byte(`"cost"`)) {
		t.Fatalf("cost with the setting off: %s", got.Body)
	}
	if _, ok := got.Header()["X-Magpie-Cost"]; ok {
		t.Fatal("header with the setting off")
	}
	// the vendor's body, with the one change magpie always makes: the
	// model named as the client asked for it
	want := strings.Replace(costChatReply, `"model":"m1"`, `"model":"fake/m1"`, 1)
	if got.Body.String() != want {
		t.Fatalf("off:\n%s\nwant what the vendor sent:\n%s", got.Body, want)
	}
}

func costHolds(ctype, encoding string) bool {
	rec := httptest.NewRecorder()
	_, tap := withCostTap(context.Background())
	cr := &costReply{ResponseWriter: rec, tap: tap}
	if ctype != "" {
		cr.Header().Set("Content-Type", ctype)
	}
	if encoding != "" {
		cr.Header().Set("Content-Encoding", encoding)
	}
	cr.WriteHeader(200)
	return cr.hold
}

func TestReplyContentEncodingPassesThrough(t *testing.T) {
	if costHolds("application/json", "gzip") {
		t.Fatal("held an encoded body")
	}
	if !costHolds("application/json", "") {
		t.Fatal("plain JSON not held")
	}
}

func TestReplyContentTypeCaseAndParams(t *testing.T) {
	for _, ct := range []string{"application/json; charset=utf-8", "Application/JSON", "APPLICATION/json;charset=UTF-8"} {
		if !costHolds(ct, "") {
			t.Fatalf("%q not held", ct)
		}
	}
	if costHolds("text/event-stream", "") || costHolds("application/jsonl", "") {
		t.Fatal("held a non-JSON reply")
	}
}

func TestResponseCostDefaultsOn(t *testing.T) {
	if !settings.Defaults().ResponseCostOn() {
		t.Fatal("response_cost must default on")
	}
	var s settings.Settings
	if err := json.Unmarshal([]byte(`{"response_cost":false}`), &s); err != nil || s.ResponseCostOn() {
		t.Fatalf("response_cost false read as on (%v)", err)
	}
}

var _ http.ResponseWriter = (*costReply)(nil)
