package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/provider"
	"github.com/yetone/magpie/internal/settings"
	"github.com/yetone/magpie/internal/usage"
)

var (
	costChatStream = sse(
		`data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m1","choices":[{"index":0,"delta":{"role":"assistant","content":"OK"},"finish_reason":null}],"usage":null}`,
		`data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":null}`,
		`data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m1","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":3,"total_tokens":15}}`,
		`data: [DONE]`)
	costChatStreamNoUsage = sse(
		`data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m1","choices":[{"index":0,"delta":{"role":"assistant","content":"OK"},"finish_reason":null}]}`,
		`data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
		`data: [DONE]`)
	costRespStream = sse(
		"event: response.created\n"+`data: {"type":"response.created","response":{"id":"r1","object":"response","model":"m1","status":"in_progress","output":[]}}`,
		"event: response.output_text.delta\n"+`data: {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"OK"}`,
		"event: response.completed\n"+`data: {"type":"response.completed","response":{"id":"r1","object":"response","model":"m1","status":"completed","output":[{"type":"message","id":"msg_1","status":"completed","role":"assistant","content":[{"type":"output_text","text":"OK","annotations":[]}]}],"usage":{"input_tokens":12,"output_tokens":3,"total_tokens":15}}}`)
)

const (
	costChatStreamReq       = `{"model":"fake/m1","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Say just OK."}]}`
	costChatStreamReqNoUsed = `{"model":"fake/m1","stream":true,"messages":[{"role":"user","content":"Say just OK."}]}`
	costRespStreamReq       = `{"model":"fake/m1","stream":true,"input":"Say just OK."}`
)

// streamData is each event's data, in order.
func streamData(body string) []string {
	var out []string
	for _, l := range strings.Split(body, "\n") {
		if d, ok := strings.CutPrefix(l, "data: "); ok {
			out = append(out, d)
		}
	}
	return out
}

// usageAt is the usage object at path in data, nil without one.
func usageAt(t *testing.T, data, path string) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal([]byte(data), &v); err != nil {
		t.Fatalf("event %s: %v", data, err)
	}
	for _, k := range strings.Split(path, ".") {
		m, _ := v[k].(map[string]any)
		v = m
	}
	return v
}

func setResponseCost(t *testing.T, on bool) {
	t.Helper()
	st := settings.Load()
	st.ResponseCost = &on
	if err := settings.Save(st); err != nil {
		t.Fatal(err)
	}
}

func TestStreamUsageChunkCarriesCost(t *testing.T) {
	setup(t, provider.Chat, &fake{reply: costChatStream})
	priceReplies(t, anyModelCosts(0.004218))
	rec := costPost(t, "/v1/chat/completions", costChatStreamReq)
	data := streamData(rec.Body.String())
	if len(data) < 2 || data[len(data)-1] != "[DONE]" {
		t.Fatalf("stream %s", rec.Body)
	}
	u := usageAt(t, data[len(data)-2], "usage")
	if u["cost"] != 0.004218 || u["prompt_tokens"] != float64(12) {
		t.Fatalf("usage chunk %s", data[len(data)-2])
	}
	d, _ := u["cost_details"].(map[string]any)
	if d["priced"] != true || d["currency"] != "USD" || d["source"] != "estimate" {
		t.Fatalf("cost_details %+v", d)
	}
	// only the chunk that carried usage carries the cost
	if n := strings.Count(rec.Body.String(), `"cost_details"`); n != 1 {
		t.Fatalf("cost %d times:\n%s", n, rec.Body)
	}
	if _, ok := rec.Header()["X-Magpie-Cost"]; ok {
		t.Fatal("X-Magpie-Cost on a stream")
	}
}

// a stream the client asked no usage of goes as it does with the
// setting off, byte for byte: with no usage, and with usage the vendor
// sent unasked
func TestStreamWithoutIncludeUsageUnchanged(t *testing.T) {
	for _, stream := range []string{costChatStreamNoUsage, costChatStream} {
		t.Run(fmt.Sprint(len(stream)), func(t *testing.T) { streamUnasked(t, stream) })
	}
}

func streamUnasked(t *testing.T, stream string) {
	setup(t, provider.Chat, &fake{reply: stream})
	priceReplies(t, anyModelCosts(0.004218))
	on := costPost(t, "/v1/chat/completions", costChatStreamReqNoUsed).Body.String()
	setResponseCost(t, false)
	off := costPost(t, "/v1/chat/completions", costChatStreamReqNoUsed).Body.String()
	if strings.Contains(on, `"cost"`) || on != off {
		t.Fatalf("on:\n%s\noff:\n%s", on, off)
	}
}

// with the setting off a stream with usage is the one magpie wrote
// before; on, it differs only by the two fields in the usage chunk
func TestStreamSettingOffUnchanged(t *testing.T) {
	setup(t, provider.Chat, &fake{reply: costChatStream})
	priceReplies(t, anyModelCosts(0.5))
	on := costPost(t, "/v1/chat/completions", costChatStreamReq).Body.String()
	setResponseCost(t, false)
	off := costPost(t, "/v1/chat/completions", costChatStreamReq).Body.String()
	if strings.Contains(off, `"cost"`) {
		t.Fatalf("cost with the setting off:\n%s", off)
	}
	add := `,"cost":0.5,"cost_details":{"attempts":[{"cost":0.5,"model":"m1","outcome":"ok","priced":true}],"currency":"USD","priced":true,"source":"estimate"}`
	if want := strings.Replace(off, `"total_tokens":15}`, `"total_tokens":15`+add+`}`, 1); on != want {
		t.Fatalf("on:\n%s\nwant:\n%s", on, want)
	}
}

func TestResponsesCompletedCarriesCost(t *testing.T) {
	setup(t, provider.Responses, &fake{reply: costRespStream})
	priceReplies(t, anyModelCosts(0.004218))
	rec := costPost(t, "/v1/responses", costRespStreamReq)
	data := streamData(rec.Body.String())
	var done string
	for _, d := range data {
		if strings.Contains(d, `"type":"response.completed"`) {
			done = d
		}
	}
	if done == "" {
		t.Fatalf("no response.completed:\n%s", rec.Body)
	}
	u := usageAt(t, done, "response.usage")
	if u["cost"] != 0.004218 || u["input_tokens"] != float64(12) {
		t.Fatalf("completed %s", done)
	}
	if n := strings.Count(rec.Body.String(), `"cost_details"`); n != 1 {
		t.Fatalf("cost %d times:\n%s", n, rec.Body)
	}
}

// streamReply is a costReply on a recorder, a stream begun on it.
func streamReply(t *testing.T) (*costReply, *httptest.ResponseRecorder, func(usage.Record)) {
	t.Helper()
	ctx, tap := withCostTap(t.Context())
	rec := httptest.NewRecorder()
	cr := &costReply{ResponseWriter: rec, tap: tap, usage: true}
	cr.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	cr.WriteHeader(200)
	return cr, rec, func(r usage.Record) { tapCost(costReq(ctx), r) }
}

func TestStreamFailoverCostSummed(t *testing.T) {
	cr, rec, tap := streamReply(t)
	priceReplies(t, fixedCost(map[string]float64{"a": 0.001, "b": 0.002}))
	tap(usage.Record{Model: "a", Status: 500, Error: "boom", HandedOn: true})
	io.WriteString(cr, ": keepalive\n")
	io.WriteString(cr, costChatStream)
	tap(usage.Record{Model: "b", Input: 5, Status: 200})
	cr.end()
	data := streamData(rec.Body.String())
	u := usageAt(t, data[len(data)-2], "usage")
	d, _ := u["cost_details"].(map[string]any)
	atts, _ := d["attempts"].([]any)
	if u["cost"] != 0.003 || len(atts) != 2 || atts[0].(map[string]any)["outcome"] != "failed" {
		t.Fatalf("usage %+v", u)
	}
	if !strings.HasPrefix(rec.Body.String(), ": keepalive\n") {
		t.Fatalf("comment lost:\n%s", rec.Body)
	}
}

// the attempt's record is appended after its stream is written: the
// usage chunk waits for it, and everything before it went at once
func TestStreamCostWhenRecordAppendedAfterChunk(t *testing.T) {
	cr, rec, tap := streamReply(t)
	priceReplies(t, anyModelCosts(0.25))
	chunks := strings.SplitAfter(costChatStream, "\n\n")
	for _, c := range chunks[:2] {
		io.WriteString(cr, c)
		cr.Flush()
	}
	if got := rec.Body.String(); got != chunks[0]+chunks[1] {
		t.Fatalf("earlier chunks held:\n%s", got)
	}
	if !rec.Flushed {
		t.Fatal("not flushed")
	}
	// the usage chunk and [DONE], written in pieces
	rest := strings.Join(chunks[2:], "")
	for i := 0; i < len(rest); i += 17 {
		io.WriteString(cr, rest[i:min(i+17, len(rest))])
		cr.Flush()
	}
	if strings.Contains(rec.Body.String(), `"usage":{`) {
		t.Fatalf("usage chunk went before its record:\n%s", rec.Body)
	}
	tap(usage.Record{Model: "m1", Input: 12, Status: 200})
	cr.end()
	data := streamData(rec.Body.String())
	if len(data) != 4 || data[3] != "[DONE]" {
		t.Fatalf("stream:\n%s", rec.Body)
	}
	if u := usageAt(t, data[2], "usage"); u["cost"] != 0.25 {
		t.Fatalf("usage chunk %s", data[2])
	}
}

// a stream that carries usage on every chunk (vLLM's continuous usage):
// only the last one has the cost, and the earlier ones go as they came
func TestStreamCostOnlyLastUsageChunk(t *testing.T) {
	cr, rec, tap := streamReply(t)
	priceReplies(t, anyModelCosts(0.25))
	a := `data: {"choices":[{"delta":{"content":"O"}}],"usage":{"prompt_tokens":1}}` + "\n\n"
	b := `data: {"choices":[{"delta":{"content":"K"}}],"usage":{"prompt_tokens":2}}` + "\n\n"
	io.WriteString(cr, a)
	io.WriteString(cr, b)
	if rec.Body.String() != a {
		t.Fatalf("first usage chunk held past the next:\n%s", rec.Body)
	}
	io.WriteString(cr, "data: [DONE]\n\n")
	tap(usage.Record{Model: "m1", Status: 200})
	cr.end()
	got := rec.Body.String()
	if strings.Count(got, `"cost_details"`) != 1 || !bytes.Contains([]byte(got), []byte(`"prompt_tokens":2,"cost":0.25`)) {
		t.Fatalf("stream:\n%s", got)
	}
}

// a stream no attempt was recorded for goes as it came
func TestStreamNoAttemptUnchanged(t *testing.T) {
	cr, rec, _ := streamReply(t)
	priceReplies(t, anyModelCosts(1))
	io.WriteString(cr, costChatStream)
	cr.end()
	if rec.Body.String() != costChatStream {
		t.Fatalf("changed:\n%s", rec.Body)
	}
}

// a held usage line goes at costHoldMax when no record comes, without the
// cost, before the handler returns
func TestStreamHeldLineGoesAtCostHoldMax(t *testing.T) {
	old := costHoldMax
	costHoldMax = 20 * time.Millisecond
	t.Cleanup(func() { costHoldMax = old })
	cr, rec, _ := streamReply(t)
	priceReplies(t, anyModelCosts(1))
	io.WriteString(cr, costChatStream)
	deadline := time.Now().Add(5 * time.Second)
	for {
		cr.stream.mu.Lock()
		got := rec.Body.String()
		cr.stream.mu.Unlock()
		if got == costChatStream {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("held past costHoldMax:\n%s", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cr.end()
	if rec.Body.String() != costChatStream {
		t.Fatalf("changed:\n%s", rec.Body)
	}
}

// a failover's first try is recorded, the last one never is before the
// hold runs out: the usage line goes without a cost, not with the first
// try's alone
func TestStreamTimeoutCarriesNoPartialCost(t *testing.T) {
	old := costHoldMax
	costHoldMax = 20 * time.Millisecond
	t.Cleanup(func() { costHoldMax = old })
	cr, rec, tap := streamReply(t)
	priceReplies(t, anyModelCosts(1))
	tap(usage.Record{Model: "a", Status: 500, Error: "boom", HandedOn: true})
	io.WriteString(cr, costChatStream)
	deadline := time.Now().Add(5 * time.Second)
	for {
		cr.stream.mu.Lock()
		got := rec.Body.String()
		cr.stream.mu.Unlock()
		if got == costChatStream {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("held past costHoldMax, or changed:\n%s", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
	tap(usage.Record{Model: "b", Status: 200})
	cr.end()
	if rec.Body.String() != costChatStream {
		t.Fatalf("changed after it went:\n%s", rec.Body)
	}
}

// a try writes several rows (its own, then its web searches): the usage
// line counts every one, not just the first
func TestStreamCostCountsEveryRowOfTheTry(t *testing.T) {
	cr, rec, tap := streamReply(t)
	priceReplies(t, fixedCost(map[string]float64{"m1": 0.001, "search": 0.002}))
	io.WriteString(cr, costChatStream)
	tap(usage.Record{Model: "m1", Input: 12, Status: 200})
	time.Sleep(10 * time.Millisecond)
	tap(usage.Record{Model: "search", Kind: "web_search", Status: 200})
	cr.end()
	data := streamData(rec.Body.String())
	if u := usageAt(t, data[len(data)-2], "usage"); u["cost"] != 0.003 {
		t.Fatalf("usage %+v", u)
	}
}

// hangUpOn is an agent that hangs up once mark has reached it.
type hangUpOn struct {
	*httptest.ResponseRecorder
	mark   string
	cancel context.CancelFunc
	hungUp bool
}

func (h *hangUpOn) Write(b []byte) (int, error) {
	n, err := h.ResponseRecorder.Write(b)
	if strings.Contains(h.Body.String(), h.mark) {
		h.hungUp = true
		h.cancel()
	}
	return n, err
}

// a relay that keeps its connection open after the last event, and an
// agent that hangs up at it (#1978): the usage line cannot wait for the
// record, which comes only once the agent has hung up; it goes, and the
// request ends
func TestStreamUsageHangUpNotStuck(t *testing.T) {
	old := costHoldMax
	costHoldMax = 50 * time.Millisecond
	t.Cleanup(func() { costHoldMax = old })
	for _, c := range []struct {
		name, path, body, stream, mark string
		proto                          provider.Protocol
	}{
		{"chat", "/v1/chat/completions", costChatStreamReq, costChatStream, "[DONE]", provider.Chat},
		{"responses", "/v1/responses", costRespStreamReq, costRespStream, `"type":"response.completed"`, provider.Responses},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &openRelay{stream: c.stream}
			setup(t, c.proto, &fake{})
			up := httptest.NewServer(f)
			t.Cleanup(up.Close)
			p := provider.Provider{ID: "fake", Name: "Fake", Key: "k", Models: []string{"m1"}}
			if c.proto == provider.Chat {
				p.Chat = up.URL + "/v1"
			} else {
				p.Responses = up.URL + "/v1"
			}
			if err := provider.Save(p); err != nil {
				t.Fatal(err)
			}
			priceReplies(t, anyModelCosts(0.25))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			agent := &hangUpOn{ResponseRecorder: httptest.NewRecorder(), mark: c.mark, cancel: cancel}
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				New().Handler().ServeHTTP(agent, httptest.NewRequest("POST", c.path, strings.NewReader(c.body)).WithContext(ctx))
			}()
			select {
			case <-finished:
			case <-time.After(20 * time.Second):
				cancel()
				<-finished
				t.Fatal("the request never ended")
			}
			if !agent.hungUp {
				t.Fatalf("the stream's end never reached the agent:\n%s", agent.Body)
			}
		})
	}
}

// openRelay streams its events and keeps the connection until the
// request is gone.
type openRelay struct{ stream string }

func (o *openRelay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	io.Copy(io.Discard, r.Body)
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	io.WriteString(w, o.stream)
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}
