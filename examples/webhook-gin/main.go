// Receive Standard Webhooks deliveries in a gin application. The one rule that matters with any framework: verify
// the RAW request body before anything parses or rebinds it — re-serialised JSON does not match the signature.
// Handle verifies, deduplicates on EventID and picks the status to answer.
//
//	EVVA_WEBHOOK_SECRETS="whsec_..." go run ./webhook-gin
//
// Deduplication is durable (./evva-state/dedup.log): a delivery retried after a restart is still a duplicate.
package main

import (
	"context"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/gin-gonic/gin"
	evvapartner "go.evvahub.com/partner"
)

func main() {
	if err := os.MkdirAll("evva-state", 0o700); err != nil {
		log.Fatal(err)
	}
	dedup, err := evvapartner.OpenFileDedupStore(filepath.Join("evva-state", "dedup.log"))
	if err != nil {
		log.Fatal(err)
	}
	defer dedup.Close()
	verifier, err := evvapartner.NewWebhookVerifier(strings.Fields(os.Getenv("EVVA_WEBHOOK_SECRETS")),
		evvapartner.WithWebhookDedup(dedup, evvapartner.DefaultDedupTTL))
	if err != nil {
		log.Fatal(err)
	}
	handle := func(_ context.Context, ev *evvapartner.Event) error {
		log.Printf("webhook %s %s for creator %s", ev.Type, ev.EventID, ev.CreatorID)
		return nil
	}
	r := gin.New()
	r.Use(gin.Recovery())
	r.POST("/webhooks/evva", func(c *gin.Context) {
		body, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
		if err != nil {
			c.Status(http.StatusBadRequest)
			return
		}
		c.Status(verifier.Handle(c.Request.Context(), c.Request.Header, body, handle).Status)
	})
	log.Fatal(r.Run(":8080"))
}
