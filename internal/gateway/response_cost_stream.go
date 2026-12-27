package gateway

import (
	"bytes"
	"net/http"
	"sync"
	"time"

	"github.com/tidwall/gjson"
)

// costStream is costReply for a stream (text/event-stream) whose client
// asked for its usage (streamAsksUsage): every line goes through as it
// comes, but the data line that carries the usage (Chat's last chunk;
// Responses' response.completed) and what follows it, which wait for the
// attempt's record, appended after the stream is written, so that it is
// in the cost. It is the last data line, so the wait delays nothing a
// client acts on before it. The wait ends at the next record, at
// costHoldMax, or when the handler returns, whichever is first: a relay
// that keeps its connection open after its last event ends the try only
// when the agent hangs up at that event (#1978), and its record comes
// after, so that line goes without the cost rather than never. A stream
// with no usage, or no recorded attempt, goes byte for byte as it came.
type costStream struct {
	mu   sync.Mutex
	w    http.ResponseWriter
	tap  *costTap
	stop chan struct{} // closed at end: a wait stops
	wg   sync.WaitGroup
	done bool
	gen  int // which held line a wait is for
	// line is the start of a line not yet known to be anything but a data
	// line; passing says the rest of the current line is not one, and goes
	// as it comes
	line    []byte
	passing bool
	// held is the usage line, at heldPath in its data, and after what was
	// written behind it
	held     []byte
	heldPath string
	after    bytes.Buffer
}

var dataPrefix = []byte("data:")

func (s *costStream) Write(b []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(b)
	for len(b) > 0 {
		i := bytes.IndexByte(b, '\n')
		part := b
		if i >= 0 {
			part = b[:i+1]
		}
		b = b[len(part):]
		if s.passing {
			if err := s.emit(part); err != nil {
				return 0, err
			}
			s.passing = i < 0
			continue
		}
		s.line = append(s.line, part...)
		if i >= 0 {
			l := s.line
			s.line = nil
			if err := s.whole(l); err != nil {
				return 0, err
			}
			continue
		}
		// a line that can no longer start "data:" goes as it comes
		if k := min(len(s.line), len(dataPrefix)); !bytes.Equal(s.line[:k], dataPrefix[:k]) {
			l := s.line
			s.line, s.passing = nil, true
			if err := s.emit(l); err != nil {
				return 0, err
			}
		}
	}
	return n, nil
}

// emit writes p, or keeps it behind a held usage line.
func (s *costStream) emit(p []byte) error {
	if s.held != nil {
		s.after.Write(p)
		return nil
	}
	_, err := s.w.Write(p)
	return err
}

// whole takes one whole line: a data line with usage is held, and any
// JSON data line after a held one sends that one as it came. lineData
// (member.go) reads where its JSON is.
func (s *costStream) whole(l []byte) error {
	at, end, ok := lineData(l)
	if !ok { // not a data line, or [DONE]
		return s.emit(l)
	}
	if err := s.release(); err != nil {
		return err
	}
	if path := usagePath(l[at:end]); path != "" {
		s.held, s.heldPath = l, path
		s.gen++
		s.wg.Add(1)
		go s.await(s.gen)
		return nil
	}
	_, err := s.w.Write(l)
	return err
}

// release writes a held line, and what followed it, unchanged.
func (s *costStream) release() error {
	if s.held == nil {
		return nil
	}
	held := s.held
	s.held = nil
	if _, err := s.w.Write(held); err != nil {
		return err
	}
	_, err := s.w.Write(s.after.Bytes())
	s.after.Reset()
	return err
}

func (s *costStream) flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = http.NewResponseController(s.w).Flush()
}

// costHoldMax is the longest a usage line waits for its attempt's
// record; a test sets it.
var costHoldMax = time.Second

// await sends held line gen unchanged at costHoldMax, unless it was sent
// already or the stream ended. The cost goes in only at end, when the
// handler has returned: a try writes several rows (its own, an advisor's,
// its web searches), and pricing at the first would leave the rest out;
// a line sent at the timeout may be missing a try (a failover's last, a
// relay's that comes after the hang-up, #1978), so it carries no cost
// rather than a wrong one.
func (s *costStream) await(gen int) {
	defer s.wg.Done()
	t := time.NewTimer(costHoldMax)
	defer t.Stop()
	select {
	case <-t.C:
	case <-s.stop:
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.gen != gen || s.held == nil {
		return
	}
	_ = s.release()
	_ = http.NewResponseController(s.w).Flush()
}

// sendHeld writes the held usage line, the request's cost in its usage
// when it has a recorded attempt, and what followed it (s.mu held).
func (s *costStream) sendHeld() {
	if total, ok := s.tap.Total(replyCoster()); ok {
		at, end, _ := lineData(s.held)
		if nd, ok := withCostAt(s.held[at:end], s.heldPath, total); ok {
			s.held = append(append(append([]byte(nil), s.held[:at]...), nd...), s.held[end:]...)
		}
	}
	_ = s.release()
	_ = http.NewResponseController(s.w).Flush()
}

// end writes what is still held, and stops any wait.
func (s *costStream) end() {
	s.mu.Lock()
	if !s.done {
		s.done = true
		close(s.stop)
		if len(s.line) > 0 {
			_ = s.emit(s.line)
			s.line = nil
		}
		if s.held != nil {
			s.sendHeld()
		}
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// usagePath is where data, one event's JSON, carries the reply's usage
// object: Chat's chunk at the top, Responses' at response.usage of
// response.completed. "" when it carries none (Chat's "usage": null).
func usagePath(data []byte) string {
	if !gjson.ValidBytes(data) {
		return ""
	}
	if gjson.GetBytes(data, "usage").IsObject() {
		return "usage"
	}
	if gjson.GetBytes(data, "type").String() == "response.completed" &&
		gjson.GetBytes(data, "response.usage").IsObject() {
		return "response.usage"
	}
	return ""
}
