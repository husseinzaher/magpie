package gateway

import (
	"bytes"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/yetone/magpie/internal/settings"
)

// replyCoster is the lookup a reply is priced by, made once per reply;
// a test sets it.
var replyCoster = recordCoster

// costReply holds a whole JSON reply until the handler is done, so that
// its usage can carry what the request cost: the attempt's record is
// appended (and tapped) while the handler runs, and the body is written
// only in end, after it. Anything else (a stream, an error, a reply that
// is not JSON) goes through as it comes, untouched.
type costReply struct {
	http.ResponseWriter
	tap     *costTap
	decided bool
	hold    bool
	code    int
	buf     bytes.Buffer
}

func (c *costReply) decide(code int) {
	c.decided = true
	// an encoded body cannot be spliced: it goes through as it came
	mt, _, _ := mime.ParseMediaType(c.Header().Get("Content-Type"))
	c.hold = code == http.StatusOK && c.Header().Get("Content-Encoding") == "" &&
		strings.EqualFold(mt, "application/json")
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
	return c.ResponseWriter.Write(b)
}

func (c *costReply) Flush() {
	if !c.hold {
		_ = http.NewResponseController(c.ResponseWriter).Flush()
	}
}

func (c *costReply) Unwrap() http.ResponseWriter { return c.ResponseWriter }

// end writes the held reply, with the cost in its usage and in the
// X-Magpie-Cost header when the request has a recorded attempt.
func (c *costReply) end() {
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
	u := gjson.GetBytes(body, "usage")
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
// for it, when the setting is on. done is for a defer.
func withReplyCost(w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, func()) {
	if !settings.Ref().ResponseCostOn() {
		return w, r, func() {}
	}
	ctx, tap := withCostTap(r.Context())
	cr := &costReply{ResponseWriter: w, tap: tap}
	return cr, r.WithContext(ctx), cr.end
}
