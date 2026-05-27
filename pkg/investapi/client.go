package investapi

import (
	"context"
	"crypto/tls"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

const (
	ProdAddr    = "invest-public-api.tinkoff.ru:443"
	SandboxAddr = "sandbox-invest-public-api.tinkoff.ru:443"
)

type Client struct {
	conn       *grpc.ClientConn
	token      string
	MarketData MarketDataStreamServiceClient
}

func NewClient(ctx context.Context, token, addr string) (*Client, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{})),
	)
	if err != nil {
		return nil, err
	}

	return &Client{
		conn:       conn,
		token:      token,
		MarketData: NewMarketDataStreamServiceClient(conn),
	}, nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}

// AuthContext добавляет Bearer-токен в metadata каждого запроса.
func (c *Client) AuthContext(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx,
		"Authorization", "Bearer "+c.token,
		"x-app-name", "tinvest-go",
	)
}
