// Receive Standard Webhooks deliveries with plain net/http. Pass the old and the new secret while rotating.
//
//	EVVA_WEBHOOK_SECRETS="whsec_new whsec_old" go run ./webhook-nethttp -addr :8080 -state ./evva-state
//
// The dedup store is PERSISTENT (a file under -state): a delivery the platform retries after this process restarted is
// still recognised as a duplicate. Run several instances against one shared store (a database implementing
// evvapartner.DedupStore) rather than one file each.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	evvapartner "go.evvahub.com/partner"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	stateDir := flag.String("state", "./evva-state", "directory of the durable dedup store")
	flag.Parse()

	// Deliveries are at-least-once: the verifier deduplicates on EventID (= webhook-id). Give it the DURABLE
	// DedupStore your feed consumer uses (one event, one id on every transport): an event handled before a restart is
	// skipped after it. The in-memory store would forget everything on restart.
	if err := os.MkdirAll(*stateDir, 0o700); err != nil {
		log.Fatal(err)
	}
	dedup, err := evvapartner.OpenFileDedupStore(filepath.Join(*stateDir, "dedup.log"))
	if err != nil {
		log.Fatal(err)
	}
	defer dedup.Close()
	verifier, err := evvapartner.NewWebhookVerifier(strings.Fields(os.Getenv("EVVA_WEBHOOK_SECRETS")),
		evvapartner.WithWebhookDedup(dedup, evvapartner.DefaultDedupTTL))
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	// Handler reads the RAW body (bounded), verifies signature and timestamp, decodes the event, skips duplicates
	// and answers 204 / 400 / 401 / 500 (500 makes the platform retry). One endpoint receives every granted
	// creator's events: route on ev.CreatorID. Keep the handler short; the answer waits for it.
	mux.Handle("/webhooks/evva", verifier.Handler(func(ctx context.Context, ev *evvapartner.Event) error {
		log.Printf("webhook %s %s for creator %s", ev.Type, ev.EventID, ev.CreatorID)
		return nil
	}))
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	// Graceful shutdown: finish the deliveries in flight (their dedup marks land), then close the store.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
