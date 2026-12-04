// Minimal connection: authenticate with client credentials from the environment and print who the application is.
//
//	EVVA_BASE_URL=https://api.<domain> EVVA_CLIENT_ID=... EVVA_CLIENT_SECRET=... go run ./connect
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	evvapartner "go.evvahub.com/partner"
)

func main() {
	cfg, err := evvapartner.ConfigFromEnv() // secrets come from the environment, never from files in the repo
	if err != nil {
		log.Fatal(err)
	}
	client, err := evvapartner.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	app, err := client.App.Me(ctx)
	if err != nil {
		log.Fatal(err) // typed: errors.As(err, &*evvapartner.AuthError) etc.
	}
	fmt.Printf("application %s (%s) in %s, scopes %v\n", app.Name, app.ID, app.Environment, app.Scopes)

	for account, err := range client.Accounts.List(nil).All(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("assigned creator %s (@%s)\n", account.CreatorID, account.Handle)
	}
}
