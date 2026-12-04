// Smoke test for a clean project: point it at a base URL with credentials from the environment and it checks, in
// order, the token, discovery, reads, the events feed and the realtime handshake — read-only unless writes are
// explicitly allowed. Exit code 0 when every check passed, 1 otherwise.
//
//	EVVA_BASE_URL=https://api.<sandbox-domain> EVVA_CLIENT_ID=... EVVA_CLIENT_SECRET=... go run ./smoke
//
// Optional:
//
//	EVVA_SMOKE_ALLOW_WRITE=1 EVVA_SMOKE_CONVERSATION=<creatorId>/<conversationId>   also sends one AI-labelled text
//	-realtime=false                                                                  skip the realtime check
//	-revoke                                                                          revoke the token at the end
//
// Use sandbox credentials (evpa_test_…). Nothing here prints a secret or a token.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	evvapartner "go.evvahub.com/partner"
)

type smoke struct {
	failed int
}

func (s *smoke) check(name string, fn func() (string, error)) {
	start := time.Now()
	detail, err := fn()
	took := time.Since(start).Round(time.Millisecond)
	if err != nil {
		s.failed++
		var apiErr *evvapartner.APIError
		if errors.As(err, &apiErr) {
			fmt.Printf("FAIL %-26s %6s  HTTP %d %s (requestId=%s)\n", name, took, apiErr.StatusCode, apiErr.Code, apiErr.RequestID)
			return
		}
		fmt.Printf("FAIL %-26s %6s  %v\n", name, took, err)
		return
	}
	fmt.Printf("ok   %-26s %6s  %s\n", name, took, detail)
}

func main() {
	withRealtime := flag.Bool("realtime", true, "check the realtime handshake")
	revoke := flag.Bool("revoke", false, "revoke the access token at the end")
	timeout := flag.Duration("timeout", 2*time.Minute, "overall deadline")
	flag.Parse()

	cfg, err := evvapartner.ConfigFromEnv()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	cfg.UserAgent = "evva-sdk-smoke"
	client, err := evvapartner.NewClient(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	s := &smoke{}
	fmt.Printf("EVVA Partner SDK %s smoke against %s\n", evvapartner.Version, client.BaseURL())

	var app *evvapartner.Application
	s.check("token (client_credentials)", func() (string, error) {
		tok, err := client.TokenSource().Token(ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s, expires in %s", evvapartner.RedactToken(tok.AccessToken), time.Until(tok.ExpiresAt).Round(time.Second)), nil
	})
	s.check("app.me", func() (string, error) {
		a, err := client.App.Me(ctx)
		app = a
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s %s scopes=%v", a.ID, a.Environment, a.Scopes), nil
	})
	s.check("app.capabilities", func() (string, error) {
		caps, err := client.App.Capabilities(ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("api %s, %d operations", caps.APIVersion, len(caps.Operations)), nil
	})
	var creatorID string
	s.check("accounts", func() (string, error) {
		page, err := client.Accounts.List(&evvapartner.ListOptions{Limit: 5}).NextPage(ctx)
		if errors.Is(err, evvapartner.Done) {
			return "no assigned creators", nil
		}
		if err != nil {
			return "", err
		}
		if len(page.Items) > 0 {
			creatorID = page.Items[0].CreatorID
		}
		return fmt.Sprintf("%d on the first page", len(page.Items)), nil
	})
	if creatorID != "" {
		s.check("conversations + messages", func() (string, error) {
			convs, err := client.Conversations.List(creatorID, &evvapartner.ConversationListOptions{ListOptions: evvapartner.ListOptions{Limit: 1}}).Collect(ctx, 1)
			if err != nil || len(convs) == 0 {
				return "no conversations", err
			}
			msgs, err := client.Messages.List(creatorID, convs[0].ID, &evvapartner.MessageListOptions{Limit: 1}).Collect(ctx, 1)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("conversation %s, %d message(s) read", convs[0].ID, len(msgs)), nil
		})
	}
	s.check("events feed", func() (string, error) {
		page, err := client.Events.List(ctx, "", 1)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%d event(s), hasMore=%v", len(page.Events), page.HasMore), nil
	})
	if *withRealtime && app != nil {
		s.check("realtime handshake", func() (string, error) {
			rtCtx, rtCancel := context.WithTimeout(ctx, 30*time.Second)
			defer rtCancel()
			connected := false
			rc, err := client.NewRealtimeClient(evvapartner.RealtimeConfig{
				ApplicationID: app.ID,
				Handler:       func(context.Context, *evvapartner.Event) error { return nil },
				OnStateChange: func(state evvapartner.RealtimeState, err error) {
					if state == evvapartner.RealtimeConnected {
						connected = true
						rtCancel()
					}
				},
			})
			if err != nil {
				return "", err
			}
			if err := rc.Run(rtCtx); err != nil {
				return "", err
			}
			if !connected {
				return "", errors.New("no welcome/subscribed within 30s")
			}
			return "hello -> welcome -> subscribed " + evvapartner.ApplicationChannel(app.ID), nil
		})
	}
	if os.Getenv("EVVA_SMOKE_ALLOW_WRITE") == "1" {
		target := os.Getenv("EVVA_SMOKE_CONVERSATION")
		s.check("send text (write)", func() (string, error) {
			creator, conversation, ok := strings.Cut(target, "/")
			if !ok {
				return "", errors.New("EVVA_SMOKE_CONVERSATION must be <creatorId>/<conversationId>")
			}
			msg, err := client.Messages.SendText(ctx, creator, conversation, "EVVA SDK smoke test (automated)")
			if err != nil {
				return "", err
			}
			return "sent " + msg.ID, nil
		})
	}
	if *revoke {
		s.check("revoke token", func() (string, error) {
			src, ok := client.TokenSource().(*evvapartner.ClientCredentialsTokenSource)
			if !ok {
				return "custom token source: skipped", nil
			}
			return "revoked", src.Revoke(ctx)
		})
	}
	if s.failed > 0 {
		fmt.Printf("%d check(s) failed\n", s.failed)
		os.Exit(1)
	}
	fmt.Println("all checks passed")
}
