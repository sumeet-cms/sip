package sip

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/livekit/sipgo"
	"github.com/livekit/sipgo/sip"
	"github.com/stretchr/testify/require"
)

// blockingClient's TransactionRequest hangs like a TCP connect to an address that drops SYNs.
type blockingClient struct{ release chan struct{} }

func (c blockingClient) TransactionRequest(*sip.Request, ...sipgo.ClientRequestOption) (sip.ClientTransaction, error) {
	<-c.release
	return nil, errors.New("connect: connection timed out")
}
func (blockingClient) WriteRequest(*sip.Request, ...sipgo.ClientRequestOption) error { return nil }
func (blockingClient) ResolveAddrPreferSRV(context.Context, string, string, int, string) (netip.AddrPort, error) {
	return netip.AddrPort{}, nil
}
func (blockingClient) Close() error { return nil }

func TestStartTransactionHonoursRingingTimeout(t *testing.T) {
	cli := blockingClient{release: make(chan struct{})}
	defer close(cli.release)
	ctx, cancel := context.WithTimeoutCause(context.Background(), 50*time.Millisecond, ErrSIPRequestTimeout)
	defer cancel()

	start := time.Now()
	tx, err := startTransaction(ctx, cli, sip.NewRequest(sip.INVITE, sip.Uri{User: "1001", Host: "example.com"}))
	require.Nil(t, tx)
	require.ErrorIs(t, err, ErrSIPRequestTimeout)
	require.Less(t, time.Since(start), time.Second, "gave up at the ringing timeout, not when the connect did")
}
