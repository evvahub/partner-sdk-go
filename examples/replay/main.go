// Replay the durable feed from a checkpoint: process everything after a given cursor again into a SEPARATE
// consumer (its own checkpoint), for example to rebuild a projection. Events are delivered at least once and the
// feed keeps them for its retention window (7 days by default).
//
//	go run ./replay -from <cursor> -consumer rebuild-2026-12-01 -state ./replay-state
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	evvapartner "go.evvahub.com/partner"
)

func main() {
	from := flag.String("from", "", "cursor to replay after (empty: the beginning of retention)")
	consumerID := flag.String("consumer", "replay", "checkpoint name of this replay")
	stateDir := flag.String("state", "./replay-state", "directory for the replay's checkpoint")
	flag.Parse()

	cfg, err := evvapartner.ConfigFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	client, err := evvapartner.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}
	checkpoints, err := evvapartner.NewFileCheckpointStore(filepath.Join(*stateDir, "checkpoints"))
	if err != nil {
		log.Fatal(err)
	}
	count := 0
	feed, err := client.NewFeedConsumer(evvapartner.FeedConfig{
		ConsumerID:  *consumerID,
		Checkpoints: checkpoints,
		StartAfter:  *from, // used only when this consumer has no checkpoint yet; a re-run continues where it stopped
		Dedup:       evvapartner.NewMemoryDedupStore(0),
		Handler: func(ctx context.Context, ev *evvapartner.Event) error {
			count++
			log.Printf("%s %s %s creator=%s conversation=%s", ev.Cursor, ev.Type, ev.EventID, ev.CreatorID, ev.ConversationID)
			return nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := feed.CatchUp(ctx); err != nil { // stops when the feed is drained
		log.Fatal(err)
	}
	log.Printf("replayed %d events; checkpoint %q", count, feed.Cursor())
}
