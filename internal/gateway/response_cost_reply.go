package gateway

import (
	"bytes"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/yetone/magpie/internal/provider"
	"github.com/yetone/magpie/internal/settings"
)

// replyCoster is the lookup a reply is priced by, made once per reply;
// a test sets it.
var replyCoster = recordCoster

// costReply holds a whole JSON reply until the handler is done, so that
// its usage can carry what the request cost: the attempt's record is
// appended (and tapped) while the handler runs, and the body is written
// only in end, after it. Anything else (a stream, an error, a reply that
// is not JSON) goes through as it comes, untouched, but for a stream's
// usage chunk (costStream).
type costReply struct {
	http.ResponseWriter
	tap     *costTap
	decided bool
	hold    bool
	code    int
	buf     bytes.Buffer
	stream  *costStream
	// usage says the client's stream carries usage it asked for: Chat's
	// include_usage, or any Responses stream (response.completed)
	usage bool
}

func (c *costReply) decide(code int) {
	c.decided = true
	// an encoded body cannot be spliced: it goes through as it came
	mt, _, _ := mime.ParseMediaType(c.Header().Get("Content-Type"))
	plain := code == http.StatusOK && c.Header().Get("Content-Encoding") == ""
	c.hold = plain && strings.EqualFold(mt, "application/json")
	if plain && c.usage && strings.EqualFold(mt, "text/event-stream") {
		c.stream = &costStream{w: c.ResponseWriter, tap: c.tap, stop: make(chan struct{})}
	}
}

func (c *costReply) WriteHeader(code int) {
	if code >= 200 && !c.decided {
		c.decide(code)
	}
	if c.hold && code >= 200 {
		c.code = code
		return
	}
	c.ResponseWriter.WriteHeader(code)
}

func (c *costReply) Write(b []byte) (int, error) {
	if !c.decided {
		c.decide(http.StatusOK)
		if c.hold {
			c.code = http.StatusOK
		}
	}
	if c.hold {
		return c.buf.Write(b)
	}
	if c.stream != nil {
		return c.stream.Write(b)
	}
	return c.ResponseWriter.Write(b)
}

func (c *costReply) Flush() {
	if c.stream != nil {
		c.stream.flush()
		return
	}
	if !c.hold {
		_ = http.NewResponseController(c.ResponseWriter).Flush()
	}
}

func (c *costReply) Unwrap() http.ResponseWriter { return c.ResponseWriter }

// end writes the held reply, with the cost in its usage and in the
// X-Magpie-Cost header when the request has a recorded attempt.
func (c *costReply) end() {
	if c.stream != nil {
		c.stream.end()
		return
	}
	if !c.hold {
		return
	}
	c.hold = false
	body := c.buf.Bytes()
	if total, ok := c.tap.Total(replyCoster()); ok {
		if nb, ok := withCost(body, total); ok {
			body = nb
			if total.Cost != nil {
				c.Header().Set("X-Magpie-Cost", strconv.FormatFloat(*total.Cost, 'f', -1, 64))
			}
			if c.Header().Get("Content-Length") != "" {
				c.Header().Set("Content-Length", strconv.Itoa(len(body)))
			}
		}
	}
	c.ResponseWriter.WriteHeader(c.code)
	_, _ = c.ResponseWriter.Write(body)
}

// withCost is body with cost and cost_details added at the end of its
// usage object, every other byte as it was. false when it has none.
func withCost(body []byte, total ResponseCost) ([]byte, bool) {
	return withCostAt(body, "usage", total)
}

// withCostAt is withCost for the usage object at path: a stream event's
// is not always at the top (Responses' response.completed).
func withCostAt(body []byte, path string, total ResponseCost) ([]byte, bool) {
	u := gjson.GetBytes(body, path)
	if !u.IsObject() {
		return nil, false
	}
	add, err := marshalPlain(total.JSON())
	if err != nil {
		return nil, false
	}
	add = bytes.TrimSpace(add)
	add = add[1 : len(add)-1] // the pair, without its braces
	end := u.Index + len(u.Raw) - 1
	if end <= u.Index || body[end] != '}' {
		return nil, false
	}
	var out bytes.Buffer
	out.Write(body[:end])
	if len(bytes.TrimSpace(body[u.Index+1:end])) > 0 {
		out.WriteByte(',')
	}
	out.Write(add)
	out.Write(body[end:])
	return out.Bytes(), true
}

// withReplyCost starts the request's cost tap, and holds a whole reply
// for it, when the setting is on. done is for a defer. body is the
// client's request, from the protocol it came in: a stream gets the cost
// only where its client asked for the usage it goes in.
func withReplyCost(w http.ResponseWriter, r *http.Request, from provider.Protocol, body []byte) (http.ResponseWriter, *http.Request, func()) {
	if !settings.Ref().ResponseCostOn() {
		return w, r, func() {}
	}
	ctx, tap := withCostTap(r.Context())
	cr := &costReply{ResponseWriter: w, tap: tap, usage: streamAsksUsage(from, body)}
	return cr, r.WithContext(ctx), cr.end
}

// streamAsksUsage says whether a stream asked for by body carries the
// usage its client asked for: Responses' always does, in
// response.completed (a Responses-shaped body sent to Chat's path too,
// chat_responses_body.go); Chat's only with stream_options.include_usage.
// Usage a vendor sends unasked goes as it came (#1978: holding it held a
// relay's [DONE], which its connection waited on the agent to hang up at).
func streamAsksUsage(from provider.Protocol, body []byte) bool {
	if from == provider.Responses || responsesShaped(body) {
		return true
	}
	return gjson.GetBytes(body, "stream_options.include_usage").Bool()
}
