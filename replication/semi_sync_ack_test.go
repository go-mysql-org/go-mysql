package replication

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/packet"
)

var errBrokenWrite = errors.New("broken write")

// brokenWriteConn can be read from, but not written to.
type brokenWriteConn struct{ net.Conn }

func (brokenWriteConn) Write([]byte) (int, error) { return 0, errBrokenWrite }

type eventHandlerFunc func(*BinlogEvent) error

func (f eventHandlerFunc) HandleEvent(e *BinlogEvent) error { return f(e) }

// TestReconnectAfterFailedSemiSyncACK checks that the syncer reconnects from
// the position after the event if its ACK cannot be sent.
func TestReconnectAfterFailedSemiSyncACK(t *testing.T) {
	errDial := errors.New("dial failed")
	errHandler := errors.New("handler failed")
	for _, tt := range []struct {
		name         string
		disableRetry bool
		handlerErr   error
		dials        int
		want         string
	}{
		{name: "reconnect", dials: 2, want: errDial.Error()},
		{name: "retry disabled", disableRetry: true, want: errBrokenWrite.Error()},
		{name: "handler error", handlerErr: errHandler, want: errHandler.Error()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, peer := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			var dials, events int
			b := NewBinlogSyncer(BinlogSyncerConfig{
				ServerID: 1, SemiSyncEnabled: true, DisableRetrySync: tt.disableRetry, MaxReconnectAttempts: 2,
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
				Dialer: func(context.Context, string, string) (net.Conn, error) {
					dials++
					return nil, errDial
				},
				SynchronousEventHandler: eventHandlerFunc(func(*BinlogEvent) error {
					events++
					return tt.handlerErr
				}),
			})
			b.nextPos = mysql.Position{Name: "binlog.000001", Pos: 4}
			b.c = &client.Conn{Conn: packet.NewConn(brokenWriteConn{c})}
			s := NewBinlogStreamer()
			b.wg.Add(1)
			go b.onStream(s)

			// An event at position 100 that asks for an ACK.
			wire := readAheadHeartbeat(0, 100)
			wire = append(wire[:5], append([]byte{SemiSyncIndicator, 1}, wire[5:]...)...)
			wire[0] += 2
			_, err := peer.Write(wire)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err = s.GetEvent(ctx)
			require.ErrorContains(t, err, tt.want)
			b.wg.Wait()
			require.Equal(t, tt.dials, dials)
			require.Equal(t, 1, events)
			require.Equal(t, mysql.Position{Name: "binlog.000001", Pos: 100}, b.nextPos)
		})
	}
}
