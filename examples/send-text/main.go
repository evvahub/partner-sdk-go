// Send a text message as the creator. The idempotency key makes a retry — by the SDK, or by you after a crash with
// the same key — send the message at most once.
//
//	go run ./send-text -creator <creatorId> -conversation <conversationId> -text "Thanks for subscribing!" -key <your-id>
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	evvapartner "go.evvahub.com/partner"
)

func main() {
	creator := flag.String("creator", "", "creator id")
	conversation := flag.String("conversation", "", "conversation id")
	text := flag.String("text", "", "message text")
	key := flag.String("key", "", "idempotency key (e.g. your own reply id); random when empty")
	expectLast := flag.String("expect-last", "", "only send if this is still the last message in the conversation")
	flag.Parse()

	cfg, err := evvapartner.ConfigFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	client, err := evvapartner.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var opts []evvapartner.RequestOption
	if *key != "" {
		opts = append(opts, evvapartner.WithIdempotencyKey(*key))
	}
	msg, err := client.Messages.Send(ctx, *creator, *conversation, evvapartner.SendMessageInput{
		Body:                  *text,
		ExpectedLastMessageID: *expectLast, // a newer buyer message makes the send fail with 409 instead of replying to stale context
		// Authorship defaults to AI_AUTOMATED (the buyer sees an AI label). Set AuthorshipAIGeneratedApproved when a
		// human approved the text.
	}, opts...)
	var conflict *evvapartner.ConflictError
	switch {
	case errors.As(err, &conflict):
		log.Fatalf("not sent: %s (%s) — re-read the conversation and compose again", conflict.Code, conflict.RequestID)
	case err != nil:
		log.Fatal(err)
	}
	fmt.Printf("sent %s at %s\n", msg.ID, msg.CreatedAt.Format(time.RFC3339))
}
