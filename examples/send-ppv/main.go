// Send a pay-per-view message. The buyer pays through the platform's own checkout; the application only sets the
// offer. Requires the write:paid_messages scope.
//
//	go run ./send-ppv -creator <id> -conversation <id> -asset <mediaAssetId> -preview <mediaAssetId> -price 1500 -currency USD
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	evvapartner "go.evvahub.com/partner"
)

func main() {
	creator := flag.String("creator", "", "creator id")
	conversation := flag.String("conversation", "", "conversation id")
	asset := flag.String("asset", "", "media asset sold behind the paywall")
	preview := flag.String("preview", "", "optional media asset shown for free")
	price := flag.Int64("price", 0, "price in minor units (cents)")
	currency := flag.String("currency", "USD", "ISO 4217 currency")
	text := flag.String("text", "Something special for you", "message text")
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

	attachments := []evvapartner.PaidAttachment{{MediaAssetID: *asset}}
	if *preview != "" {
		attachments = append(attachments, evvapartner.PaidAttachment{MediaAssetID: *preview, FreeSample: true})
	}
	msg, err := client.PaidMessages.Send(ctx, *creator, *conversation, evvapartner.PaidMessageInput{
		Body:        *text,
		Price:       evvapartner.MinorUnits(*price, *currency), // money is a decimal string of minor units, never a float
		Attachments: attachments,
		BlurPreview: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("offered %s for %s %s\n", msg.MessageRef, msg.Paid.PriceMinor, msg.Paid.Currency)
	// The purchase arrives later as a ppv.purchased event (EventStream) or via Messages.Status.
}
