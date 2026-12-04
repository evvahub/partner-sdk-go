// Coordinate with people: hold the conversation's lease (60 s, renewed automatically at a third of its life), reply
// under it with the last message you read, or hand the conversation to a person. Under a live lease every send and edit
// MUST carry the lease's current fencing token — a token-less send is refused even from the holder — so the reply goes
// through the HeldLease, which attaches the token itself (client.Messages.Send inside HoldLease would as well). A person
// taking over or replying makes the lease lost: HoldLease cancels fn's context (context.Cause is a *LeaseLostError) and
// any further send under it is refused locally. Route your lease.lost events through
// client.Conversations.ObserveLeaseEvent.
//
//	go run ./lease-handoff -creator <id> -conversation <id> -reply "Happy to help!"          # reply under the lease
//	go run ./lease-handoff -creator <id> -conversation <id> -handoff buyer_requested_human  # hand off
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
	reply := flag.String("reply", "", "text to send under the lease")
	handoff := flag.String("handoff", "", "hand the conversation to a person with this reason code instead of replying")
	flag.Parse()

	cfg, err := evvapartner.ConfigFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	client, err := evvapartner.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	err = client.Conversations.HoldLease(ctx, *creator, *conversation, func(ctx context.Context, lease *evvapartner.HeldLease) error {
		if *handoff != "" {
			token := lease.FencingToken() // the handoff releases this lease
			res, err := client.Conversations.Handoff(ctx, *creator, *conversation, evvapartner.HandoffInput{Reason: *handoff, FencingToken: &token})
			if err == nil {
				fmt.Println("handed off:", res.Status)
			}
			return err
		}
		// Read the latest context before replying, and make the reply conditional on it.
		latest, err := client.Messages.List(*creator, *conversation, &evvapartner.MessageListOptions{Limit: 1}).Collect(ctx, 1)
		if err != nil {
			return err
		}
		in := evvapartner.SendMessageInput{Body: *reply}
		if len(latest) == 1 {
			in.ExpectedLastMessageID = latest[0].ID
		}
		msg, err := lease.Send(ctx, in) // carries the lease's current fencing token
		if err == nil {
			fmt.Printf("replied %s under lease %s\n", msg.ID, lease.FencingToken())
		}
		return err
	})
	var paused *evvapartner.AutomationPausedError
	var held *evvapartner.LeaseHeldError
	var advanced *evvapartner.ConversationAdvancedError
	switch {
	case errors.As(err, &paused): // never loop into it: a person is handling the conversation
		log.Printf("a person replied; automation resumes in %s", paused.RetryAfter)
	case errors.As(err, &held):
		log.Printf("someone else is answering; free in %s", held.RetryAfter)
	case errors.As(err, &advanced):
		log.Printf("the buyer wrote meanwhile; re-read before replying")
	case evvapartner.IsLeaseRefusal(err): // the lease was lost or the token is stale: a person has the conversation
		log.Printf("the conversation is no longer ours: %v", err)
	case err != nil:
		log.Fatal(err)
	}
}
