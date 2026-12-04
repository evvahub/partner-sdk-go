package evvapartner

import (
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// A per-call header naming a reserved one — ONE list, any letter case — refuses the call locally: a
// *ReservedHeaderError, nothing sent (not even the token request). Other headers are sent as given.
func TestWithHeaderRefusesReservedHeadersLocally(t *testing.T) {
	m := newMockAPI(t)
	var mu sync.Mutex
	var seen []http.Header
	m.handle("GET", opGetApplicationMe.Path, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Header.Clone())
		mu.Unlock()
		writeJSON(w, 200, map[string]any{"id": "app1"})
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	if len(ReservedHeaders()) != 11 {
		t.Fatalf("ReservedHeaders() = %v", ReservedHeaders())
	}
	for _, name := range ReservedHeaders() {
		for _, spelled := range []string{name, strings.ToLower(name), strings.ToUpper(name)} {
			_, err := c.API.GetApplicationMe(ctx, WithHeader("X-Creator-Id", "cr1"), WithHeader(spelled, "x"))
			var reserved *ReservedHeaderError
			if !errors.As(err, &reserved) || reserved.Name != spelled || !errors.Is(err, ErrReservedHeader) {
				t.Errorf("WithHeader(%q) = %v, want a local *ReservedHeaderError", spelled, err)
			}
		}
	}
	// A pager reports it on its first page too.
	if _, err := c.API.ListFansPager("cr1", nil, WithHeader("authorization", "Bearer x")).Collect(ctx, 0); !errors.Is(err, ErrReservedHeader) {
		t.Errorf("pager: %v", err)
	}
	mu.Lock()
	n := len(seen)
	mu.Unlock()
	if n != 0 || m.calls() != 0 {
		t.Fatalf("%d API request(s), %d token request(s) were sent for refused calls", n, m.calls())
	}
	if _, err := c.API.GetApplicationMe(ctx, WithHeader("X-Creator-Id", "cr1"), WithHeader("X-Trace", "t1")); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || seen[0].Get("X-Creator-Id") != "cr1" || seen[0].Get("X-Trace") != "t1" {
		t.Fatalf("headers sent = %v", seen)
	}
}
