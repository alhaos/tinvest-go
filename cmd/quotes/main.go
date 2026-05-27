package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/alhaos/tinvest-go/pkg/investapi"
)

func main() {
	token := os.Getenv("TINVEST_TOKEN")
	if token == "" {
		log.Fatal("set TINVEST_TOKEN environment variable")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := investapi.NewClient(ctx, token, investapi.SandboxAddr)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer client.Close()

	log.Println("connected, subscribing...")

	// FIGI Сбера: BBG004730N88
	configs := []investapi.StreamConfig{
		{
			InstrumentID: "BBG004730N88",
			Sub:          investapi.SubLastPrice,
		},
		{
			InstrumentID: "BBG004730N88",
			Sub:          investapi.SubCandles,
			Interval:     investapi.SubscriptionInterval_SUBSCRIPTION_INTERVAL_ONE_MINUTE,
		},
	}

	err = client.StreamMarketData(ctx, configs, func(ev investapi.QuoteEvent) {
		switch ev.Type {
		case "last_price":
			fmt.Printf("PRICE  %s  %.4f\n",
				ev.LastPrice.InstrumentUid,
				quotation(ev.LastPrice.Price),
			)
		case "candle":
			c := ev.Candle
			fmt.Printf("CANDLE %s  O=%.4f H=%.4f L=%.4f C=%.4f vol=%d\n",
				c.InstrumentUid,
				quotation(c.Open),
				quotation(c.High),
				quotation(c.Low),
				quotation(c.Close),
				c.Volume,
			)
		}
	})
	if err != nil {
		log.Fatalf("stream: %v", err)
	}
}

func quotation(q *investapi.Quotation) float64 {
	if q == nil {
		return 0
	}
	return float64(q.Units) + float64(q.Nano)/1e9
}
