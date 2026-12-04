package evvapartner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.evvahub.com/partner/model"
)

// The reaction, pin and unpin writes under a hold carry the lease's token too; a lease write refused 409
// STALE_FENCING_TOKEN or LEASE_HELD marks the hold LOST — later writes are refused locally and no release is sent; tokens
// are opaque.

// writeRecorder answers the send, reaction, pin and unpin routes of cr1/cv1 and records "<METHOD> <route> <token>".
// fail, when it returns a code, answers that 409 instead.
type writeRecorder struct {
	mu   sync.Mutex
	seen []string
	fail atomic.Value // string: the 409 code the next write is answered with ("" = success)
}

func (r *writeRecorder) log() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.seen...)
}

func (r *writeRecorder) serve(m *mockAPI) {
	r.fail.Store("")
	base := "/partner/v1/accounts/cr1/conversations/cv1"
	answer := func(route string, ok func(w http.ResponseWriter)) http.HandlerFunc {
		return func(w http.ResponseWriter, req *http.Request) {
			tok := req.URL.Query().Get("fencingToken")
			if b, _ := io.ReadAll(req.Body); len(b) > 0 {
				var body map[string]any
				_ = json.Unmarshal(b, &body)
				tok, _ = body["fencingToken"].(string)
			}
			if tok == "" {
				tok = "<none>"
			}
			r.mu.Lock()
			r.seen = append(r.seen, req.Method+" "+route+" "+tok)
			r.mu.Unlock()
			if code := r.fail.Load().(string); code != "" {
				if code == CodeAutomationPaused {
					w.Header().Set("Retry-After", "300")
				}
				writeJSON(w, 409, map[string]any{"code": code, "error": "refused"})
				return
			}
			ok(w)
		}
	}
	m.handle("POST", base+"/messages", answer("send", func(w http.ResponseWriter) {
		writeJSON(w, 201, map[string]any{"message": map[string]any{"id": "m1", "conversationId": "cv1"}})
	}))
	m.handle("POST", base+"/messages/m1/reactions", answer("react", func(w http.ResponseWriter) {
		writeJSON(w, 200, map[string]any{"reaction": map[string]any{"kind": "heart", "active": true}})
	}))
	m.handle("PUT", base+"/pin", answer("pin", func(w http.ResponseWriter) { w.WriteHeader(http.StatusNoContent) }))
	m.handle("DELETE", base+"/pin", answer("unpin", func(w http.ResponseWriter) { w.WriteHeader(http.StatusNoContent) }))
}

func TestHeldLeaseReactPinAndUnpinCarryTheCurrentToken(t *testing.T) {
	m := newMockAPI(t)
	actions := leaseServer(t, m, "cv1", func() string { return "7" }, nil)
	var rec writeRecorder
	rec.serve(m)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	err := c.Conversations.HoldLease(ctx, "cr1", "cv1", func(ctx context.Context, held *HeldLease) error {
		stale := model.FlexString("3") // the hold's current token replaces whatever the input carried
		if _, err := held.React(ctx, "m1", model.ToggleMessageReactionRequest{Kind: "heart", FencingToken: &stale}); err != nil {
			return err
		}
		if err := held.Pin(ctx, model.PinMessageRequest{MessageRef: "m1"}); err != nil {
			return err
		}
		return held.Unpin(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fmt.Sprint(rec.log()), "[POST react 7 PUT pin 7 DELETE unpin 7]"; got != want {
		t.Fatalf("writes = %s, want %s", got, want)
	}
	if got := strings.Join(*actions, ","); got != "acquire,release" {
		t.Fatalf("lease actions = %s", got)
	}
}

func TestALeaseWriteRefusedStaleOrHeldMarksTheHoldLost(t *testing.T) {
	type write struct {
		name string
		do   func(ctx context.Context, c *Client, held *HeldLease) error
	}
	writes := []write{
		{"held.Send", func(ctx context.Context, _ *Client, held *HeldLease) error {
			_, err := held.SendText(ctx, "a")
			return err
		}},
		{"held.React", func(ctx context.Context, _ *Client, held *HeldLease) error {
			_, err := held.React(ctx, "m1", model.ToggleMessageReactionRequest{Kind: "heart"})
			return err
		}},
		{"held.Pin", func(ctx context.Context, _ *Client, held *HeldLease) error {
			return held.Pin(ctx, model.PinMessageRequest{MessageRef: "m1"})
		}},
		{"held.Unpin", func(ctx context.Context, _ *Client, held *HeldLease) error { return held.Unpin(ctx) }},
		// A write through the client's services under the hold's token is a lease write too.
		{"Messages.Send", func(ctx context.Context, c *Client, _ *HeldLease) error {
			_, err := c.Messages.SendText(ctx, "cr1", "cv1", "b")
			return err
		}},
	}
	for _, code := range []string{CodeStaleFencingToken, CodeLeaseHeld} {
		for _, w := range writes {
			t.Run(code+"/"+w.name, func(t *testing.T) {
				m := newMockAPI(t)
				actions := leaseServer(t, m, "cv1", func() string { return "7" }, nil)
				var rec writeRecorder
				rec.serve(m)
				c, _ := m.newTestClient(t, nil)
				ctx := ctxTimeout(t, 5*time.Second)
				var refused, after, afterPin error
				var lost error
				var holdEnded bool
				_ = c.Conversations.HoldLease(ctx, "cr1", "cv1", func(holdCtx context.Context, held *HeldLease) error {
					rec.fail.Store(code)
					refused = w.do(ctx, c, held)
					lost = held.Lost()
					holdEnded = holdCtx.Err() != nil
					rec.fail.Store("")
					_, after = held.SendText(ctx, "c")
					afterPin = held.Pin(ctx, model.PinMessageRequest{MessageRef: "m1"})
					return nil
				})
				var stale *StaleFencingTokenError
				var heldErr *LeaseHeldError
				if (code == CodeStaleFencingToken && !errors.As(refused, &stale)) || (code == CodeLeaseHeld && !errors.As(refused, &heldErr)) {
					t.Fatalf("the refused write = %v, want the typed 409 %s", refused, code)
				}
				var l *LeaseLostError
				if !errors.As(lost, &l) || l.Reason != code || !holdEnded {
					t.Fatalf("Lost() = %v, hold context ended %v: the hold is not marked lost", lost, holdEnded)
				}
				for i, err := range []error{after, afterPin} {
					if !errors.As(err, &l) || !IsLeaseRefusal(err) {
						t.Errorf("write %d after the loss = %v, want a local *LeaseLostError", i, err)
					}
				}
				if got := rec.log(); len(got) != 1 || !strings.HasSuffix(got[0], " 7") {
					t.Fatalf("requests = %v: only the refused write may reach the API", got)
				}
				if got := strings.Join(*actions, ","); got != "acquire" {
					t.Fatalf("lease actions = %s: a lost hold is never released", got)
				}
			})
		}
	}
}

func TestAnUnrelatedRefusalLeavesTheHoldAlive(t *testing.T) {
	m := newMockAPI(t)
	actions := leaseServer(t, m, "cv1", func() string { return "7" }, nil)
	var rec writeRecorder
	rec.serve(m)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	_ = c.Conversations.HoldLease(ctx, "cr1", "cv1", func(holdCtx context.Context, held *HeldLease) error {
		rec.fail.Store(CodeConversationAdvanced)
		if _, err := held.SendText(ctx, "a"); err == nil {
			t.Error("the 409 CONVERSATION_ADVANCED was not returned")
		}
		rec.fail.Store("")
		if held.Lost() != nil || holdCtx.Err() != nil {
			t.Errorf("a CONVERSATION_ADVANCED refusal ended the hold: %v", held.Lost())
		}
		if err := held.Pin(ctx, model.PinMessageRequest{MessageRef: "m1"}); err != nil {
			t.Error(err)
		}
		return nil
	})
	if got := strings.Join(*actions, ","); got != "acquire,release" {
		t.Fatalf("lease actions = %s", got)
	}
}

// Fencing tokens are opaque — never ordered. With two live holds on one conversation the most recently acquired
// one supplies the token, even when it is "smaller" or shorter than the older one.
func TestTheNewestHoldSuppliesTheTokenNotTheGreatest(t *testing.T) {
	m := newMockAPI(t)
	var n atomic.Int64
	tokens := []string{"zz-older", "a-newer"}
	leaseServer(t, m, "cv1", func() string { return tokens[min(int(n.Add(1))-1, 1)] }, nil)
	var rec writeRecorder
	rec.serve(m)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	err := c.Conversations.HoldLease(ctx, "cr1", "cv1", func(ctx context.Context, outer *HeldLease) error {
		return c.Conversations.HoldLease(ctx, "cr1", "cv1", func(ctx context.Context, inner *HeldLease) error {
			if outer.FencingToken() != "zz-older" || inner.FencingToken() != "a-newer" {
				t.Errorf("tokens %s / %s", outer.FencingToken(), inner.FencingToken())
			}
			_, err := c.Messages.SendText(ctx, "cr1", "cv1", "x")
			return err
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(rec.log()); got != "[POST send a-newer]" {
		t.Fatalf("writes = %s, want the newest hold's token", got)
	}
}

// AUTOMATION_PAUSED is temporary: a person's reply pauses automation for a while. It comes back typed, with its
// Retry-After, and the hold lives on — on a write and on a renewal alike. Only STALE_FENCING_TOKEN / LEASE_HELD end it.
func TestAutomationPausedKeepsTheHold(t *testing.T) {
	m := newMockAPI(t)
	var renewals atomic.Int64
	actions := leaseServer(t, m, "cv1", func() string { return "7" }, func() (int, map[string]any) {
		if renewals.Add(1) <= 2 {
			return 409, map[string]any{"code": CodeAutomationPaused, "error": "a person replied"}
		}
		return 200, nil
	})
	var rec writeRecorder
	rec.serve(m)
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	err := c.Conversations.HoldLease(ctx, "cr1", "cv1", func(holdCtx context.Context, held *HeldLease) error {
		rec.fail.Store(CodeAutomationPaused)
		_, err := held.SendText(ctx, "a")
		var paused *AutomationPausedError
		if !errors.As(err, &paused) || paused.RetryAfter != 300*time.Second || !IsLeaseRefusal(err) {
			t.Errorf("the paused write = %v, want *AutomationPausedError with RetryAfter 5m", err)
		}
		rec.fail.Store("")
		for renewals.Load() < 3 && holdCtx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		if held.Lost() != nil || holdCtx.Err() != nil {
			t.Errorf("AUTOMATION_PAUSED ended the hold: %v", held.Lost())
		}
		return held.Pin(ctx, model.PinMessageRequest{MessageRef: "m1"})
	}, WithLeaseRenewEvery(20*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(rec.log()); got != "[POST send 7 PUT pin 7]" {
		t.Fatalf("writes = %s", got)
	}
	if got := strings.Join(*actions, ","); !strings.HasPrefix(got, "acquire,renew,renew,renew") || !strings.HasSuffix(got, ",release") {
		t.Fatalf("lease actions = %s: the kept hold is renewed and released", got)
	}
}
