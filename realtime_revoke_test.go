package evvapartner

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRealtimeSubscriptionRevokedResubscribesOncePacedAndRestores(t *testing.T) {
	m := newMockAPI(t)
	gaps := &gapRecorder{}
	resubscribedAfter := make(chan time.Duration, 1)
	newRTServer(t, m, func(n int, c *rtConn) {
		if c.handshake("dddddddd-0000-4000-8000-000000000001", nil, nil) == nil {
			return
		}
		c.event(testChannel, 1, envelope("e1", "c1"))
		c.expectAck(testChannel, 1)
		ch := testChannel
		revoked := time.Now()
		c.send("error", "", &ch, nil, map[string]any{"code": "SUBSCRIPTION_REVOKED", "detail": "channel '" + ch + "' access withdrawn"})
		sub := c.next("subscribe", 5*time.Second)
		if sub == nil {
			return
		}
		resubscribedAfter <- time.Since(revoked)
		c.send("subscribed", sub["frameId"].(string), nil, nil, map[string]any{"granted": []string{testChannel}, "denied": []string{}})
		c.event(testChannel, 1, envelope("e2", "c2")) // the regranted channel starts a new stream
		c.expectAck(testChannel, 1)
		_ = c.waitClosed(10 * time.Second)
	})
	handled := make(chan string, 4)
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { handled <- ev.EventID; return nil },
		func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record })
	cancel, done := runInBackground(rc)
	select {
	case d := <-resubscribedAfter:
		if d < 900*time.Millisecond {
			t.Fatalf("re-subscribed after %v; the first drop is paced 1 s", d)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("no re-subscribe after SUBSCRIPTION_REVOKED")
	}
	for _, want := range []string{"e1", "e2"} {
		select {
		case id := <-handled:
			if id != want {
				t.Fatalf("handled %s, want %s", id, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s not handled", want)
		}
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	if gaps.reasons() != "subscription_revoked,subscription_restored" {
		t.Fatalf("gaps = %q", gaps.reasons())
	}
}

func TestRealtimeSubscriptionRevokedThenDeniedStops(t *testing.T) {
	m := newMockAPI(t)
	gaps := &gapRecorder{}
	srv := newRTServer(t, m, func(n int, c *rtConn) {
		if c.handshake("eeeeeeee-0000-4000-8000-000000000001", nil, nil) == nil {
			return
		}
		ch := testChannel
		c.send("error", "", &ch, nil, map[string]any{"code": "SUBSCRIPTION_REVOKED", "detail": "channel '" + ch + "' access withdrawn"})
		sub := c.next("subscribe", 5*time.Second)
		if sub == nil {
			return
		}
		c.send("subscribed", sub["frameId"].(string), nil, nil, map[string]any{"granted": []string{}, "denied": []string{testChannel}})
		_ = c.waitClosed(10 * time.Second)
	})
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { return nil },
		func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record })
	_, done := runInBackground(rc)
	err := waitDone(t, done)
	var denied *SubscriptionDeniedError
	if !errors.As(err, &denied) || len(denied.Channels) != 1 || denied.Channels[0] != testChannel {
		t.Fatalf("Run = %T %v", err, err)
	}
	if gaps.reasons() != "subscription_revoked,subscription_denied" {
		t.Fatalf("gaps = %q", gaps.reasons())
	}
	if srv.count() != 1 {
		t.Fatalf("connections = %d: a denial must not reconnect", srv.count())
	}
}

func TestRealtimeIgnoresARevocationForAChannelItDoesNotHold(t *testing.T) {
	m := newMockAPI(t)
	gaps := &gapRecorder{}
	newRTServer(t, m, func(n int, c *rtConn) {
		if c.handshake("ffffffff-0000-4000-8000-000000000001", nil, nil) == nil {
			return
		}
		other := ApplicationChannel("c00000000000000000000other")
		c.send("error", "", &other, nil, map[string]any{"code": "SUBSCRIPTION_REVOKED", "detail": "channel '" + other + "' access withdrawn"})
		c.event(testChannel, 1, envelope("e1", "c1"))
		c.expectAck(testChannel, 1)
		_ = c.waitClosed(10 * time.Second)
	})
	handled := make(chan string, 2)
	c, _ := m.newTestClient(t, nil)
	rc := newRealtime(t, c, func(ctx context.Context, ev *Event) error { handled <- ev.EventID; return nil },
		func(cfg *RealtimeConfig) { cfg.OnGap = gaps.record })
	cancel, done := runInBackground(rc)
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("event not handled")
	}
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
	if gaps.reasons() != "" {
		t.Fatalf("gaps = %q", gaps.reasons())
	}
}
