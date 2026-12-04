// Receive messages with low latency (realtime) and without loss (the durable feed fills every gap), with durable
// checkpoint and dedup state on disk, and a graceful stop on SIGINT/SIGTERM.
//
//	EVVA_BASE_URL=... EVVA_CLIENT_ID=... EVVA_CLIENT_SECRET=... go run ./receive -state ./state
package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	evvapartner "go.evvahub.com/partner"
)

func main() {
	stateDir := flag.String("state", "./evva-state", "directory for the checkpoint and dedup files (persistent disk)")
	consumerID := flag.String("consumer", "my-bot", "checkpoint name; one running instance per name")
	flag.Parse()

	cfg, err := evvapartner.ConfigFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil)) // the SDK never logs secrets or tokens
	client, err := evvapartner.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}

	checkpoints, err := evvapartner.NewFileCheckpointStore(filepath.Join(*stateDir, "checkpoints"))
	if err != nil {
		log.Fatal(err)
	}
	dedup, err := evvapartner.OpenFileDedupStore(filepath.Join(*stateDir, "dedup.log"))
	if err != nil {
		log.Fatal(err)
	}
	defer dedup.Close()

	stream, err := client.NewEventStream(evvapartner.EventStreamConfig{
		ConsumerID:  *consumerID,
		Checkpoints: checkpoints,
		Dedup:       dedup,
		Handler: func(ctx context.Context, ev *evvapartner.Event) error {
			switch ev.Type {
			case evvapartner.EventMessageReceived:
				var data evvapartner.MessageEventData
				if err := ev.DecodeData(&data); err != nil {
					return err
				}
				// Re-read the authoritative message over REST and act on it. Returning nil acknowledges the event;
				// returning an error has it delivered again.
				log.Printf("message %s in conversation %s for creator %s (via %s)", data.MessageID, data.ConversationID, ev.CreatorID, ev.Source)
			case evvapartner.EventAccessRevoked:
				log.Printf("access revoked for creator %s: stop acting for them and delete what policy requires", ev.CreatorID)
			}
			return nil
		},
		OnCursorExpired: func(ctx context.Context, expired *evvapartner.CursorExpiredError) (string, error) {
			// Down longer than the feed's retention: resync conversations over REST (Conversations.List with
			// UpdatedSince), then continue from the start of retention.
			log.Printf("checkpoint expired (%s): resyncing", expired.RequestID)
			return "", nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := stream.Run(ctx); err != nil { // returns nil after a graceful stop
		log.Fatal(err)
	}
	log.Printf("stopped at checkpoint %q", stream.Cursor())
}
