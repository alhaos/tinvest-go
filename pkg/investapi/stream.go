package investapi

import (
	"context"
	"fmt"
	"io"
)

// QuoteEvent — одно событие из стрима.
type QuoteEvent struct {
	Type      string // "candle" | "trade" | "last_price" | "orderbook"
	Candle    *Candle
	Trade     *Trade
	LastPrice *LastPrice
	Orderbook *StreamOrderBook
}

// StreamOrderBook — стакан из стрима.
type StreamOrderBook struct {
	Depth        int32
	Bids         []*PriceLevel
	Asks         []*PriceLevel
	InstrumentID string
}

// PriceLevel — одна строка стакана.
type PriceLevel struct {
	Price    float64
	Quantity int64
}

// StreamConfig — что и на какой инструмент подписаться.
type StreamConfig struct {
	InstrumentID string
	Sub          SubscriptionType
	Interval     SubscriptionInterval // только для SubCandles
	Depth        int32                // только для SubOrderbook
}

type SubscriptionType int

const (
	SubCandles SubscriptionType = iota
	SubOrderbook
	SubTrades
	SubLastPrice
)

// StreamMarketData открывает bidirectional gRPC стрим и вызывает handler
// для каждого входящего события. Завершается при отмене ctx.
func (c *Client) StreamMarketData(
	ctx context.Context,
	configs []StreamConfig,
	handler func(QuoteEvent),
) error {
	stream, err := c.MarketData.MarketDataStream(c.AuthContext(ctx))
	if err != nil {
		return fmt.Errorf("open stream: %w", err)
	}

	for _, cfg := range configs {
		req, err := buildRequest(cfg)
		if err != nil {
			return err
		}
		if err := stream.Send(req); err != nil {
			return fmt.Errorf("subscribe %s: %w", cfg.InstrumentID, err)
		}
	}

	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("recv: %w", err)
		}
		if ev, ok := parseResponse(resp); ok {
			handler(ev)
		}
	}
}

func buildRequest(cfg StreamConfig) (*MarketDataRequest, error) {
	action := SubscriptionAction_SUBSCRIPTION_ACTION_SUBSCRIBE

	switch cfg.Sub {
	case SubCandles:
		interval := cfg.Interval
		if interval == 0 {
			interval = SubscriptionInterval_SUBSCRIPTION_INTERVAL_ONE_MINUTE
		}
		return &MarketDataRequest{
			Payload: &MarketDataRequest_SubscribeCandlesRequest{
				SubscribeCandlesRequest: &SubscribeCandlesRequest{
					SubscriptionAction: action,
					Instruments: []*CandleInstrument{
						{InstrumentId: cfg.InstrumentID, Interval: interval},
					},
				},
			},
		}, nil

	case SubOrderbook:
		depth := cfg.Depth
		if depth == 0 {
			depth = 10
		}
		return &MarketDataRequest{
			Payload: &MarketDataRequest_SubscribeOrderBookRequest{
				SubscribeOrderBookRequest: &SubscribeOrderBookRequest{
					SubscriptionAction: action,
					Instruments: []*OrderBookInstrument{
						{InstrumentId: cfg.InstrumentID, Depth: depth},
					},
				},
			},
		}, nil

	case SubTrades:
		return &MarketDataRequest{
			Payload: &MarketDataRequest_SubscribeTradesRequest{
				SubscribeTradesRequest: &SubscribeTradesRequest{
					SubscriptionAction: action,
					Instruments: []*TradeInstrument{
						{InstrumentId: cfg.InstrumentID},
					},
				},
			},
		}, nil

	case SubLastPrice:
		return &MarketDataRequest{
			Payload: &MarketDataRequest_SubscribeLastPriceRequest{
				SubscribeLastPriceRequest: &SubscribeLastPriceRequest{
					SubscriptionAction: action,
					Instruments: []*LastPriceInstrument{
						{InstrumentId: cfg.InstrumentID},
					},
				},
			},
		}, nil
	}

	return nil, fmt.Errorf("unknown subscription type %d", cfg.Sub)
}

func parseResponse(resp *MarketDataResponse) (QuoteEvent, bool) {
	switch p := resp.Payload.(type) {
	case *MarketDataResponse_Candle:
		return QuoteEvent{Type: "candle", Candle: p.Candle}, true

	case *MarketDataResponse_Trade:
		return QuoteEvent{Type: "trade", Trade: p.Trade}, true

	case *MarketDataResponse_LastPrice:
		return QuoteEvent{Type: "last_price", LastPrice: p.LastPrice}, true

	case *MarketDataResponse_Orderbook:
		ob := p.Orderbook
		bids := make([]*PriceLevel, 0, len(ob.Bids))
		asks := make([]*PriceLevel, 0, len(ob.Asks))
		for _, b := range ob.Bids {
			bids = append(bids, &PriceLevel{Price: quotationToFloat(b.Price), Quantity: b.Quantity})
		}
		for _, a := range ob.Asks {
			asks = append(asks, &PriceLevel{Price: quotationToFloat(a.Price), Quantity: a.Quantity})
		}
		return QuoteEvent{
			Type: "orderbook",
			Orderbook: &StreamOrderBook{
				Depth:        ob.Depth,
				Bids:         bids,
				Asks:         asks,
				InstrumentID: ob.InstrumentUid,
			},
		}, true
	}

	return QuoteEvent{}, false
}

// quotationToFloat конвертирует T-Invest Quotation в float64.
// value = units + nano/1e9
func quotationToFloat(q *Quotation) float64 {
	if q == nil {
		return 0
	}
	return float64(q.Units) + float64(q.Nano)/1e9
}
