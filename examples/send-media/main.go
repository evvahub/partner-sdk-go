// Upload a file into the creator's Vault and send it in a message. The file is streamed, never held in memory, and
// the storage upload never sees the application's bearer token.
//
//	go run ./send-media -creator <creatorId> -conversation <conversationId> -file ./photo.jpg -mime image/jpeg -text "For you"
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	evvapartner "go.evvahub.com/partner"
	"go.evvahub.com/partner/model"
)

func main() {
	creator := flag.String("creator", "", "creator id")
	conversation := flag.String("conversation", "", "conversation id")
	path := flag.String("file", "", "file to upload")
	mime := flag.String("mime", "image/jpeg", "content type")
	kind := flag.String("kind", "image", "media kind")
	text := flag.String("text", "", "optional caption text")
	flag.Parse()

	cfg, err := evvapartner.ConfigFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	client, err := evvapartner.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	f, err := os.Open(*path)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		log.Fatal(err)
	}
	// *os.File is seekable: the SDK hashes it in one pass, rewinds, and can retry the storage PUT.
	asset, err := client.Media.Upload(ctx, *creator, evvapartner.UploadInput{
		Kind: *kind, MimeType: *mime, Size: info.Size(), Body: f,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("uploaded asset %s (%s)\n", asset.ID, asset.Status)

	// A freshly uploaded asset is processed and moderated first. Media ready/failed has no event, so poll its status with
	// backoff and jitter until it settles.
	settled, err := client.Media.WaitForMediaAsset(ctx, *creator, asset.ID, evvapartner.PollOptions{MaxWait: 5 * time.Minute})
	if err != nil {
		log.Fatal(err)
	}
	if settled.Status != model.MediaStatusReady {
		log.Fatalf("asset %s settled as %s; not sending it", asset.ID, settled.Status)
	}
	msg, err := client.Messages.Send(ctx, *creator, *conversation, evvapartner.SendMessageInput{
		Body: *text, Attachments: []string{asset.ID},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("sent %s\n", msg.ID)
}
