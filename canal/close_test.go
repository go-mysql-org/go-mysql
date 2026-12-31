package canal

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/test_util"
)

// TestCloseDuringStart checks that Run returns no error if Close interrupts it
// while the syncer waits for a server that does not answer.
func TestCloseDuringStart(t *testing.T) {
	var stall atomic.Bool
	stalled := make(chan struct{}, 1)
	cfg := NewDefaultConfig()
	cfg.Addr = fmt.Sprintf("%s:%s", *test_util.MysqlHost, *test_util.MysqlPort)
	cfg.User = "root"
	if test_util.ServerFlavor != "" {
		cfg.Flavor = test_util.ServerFlavor
	}
	cfg.Dump.ExecutionPath = ""
	cfg.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if stall.Load() {
			c, s := net.Pipe()
			t.Cleanup(func() { s.Close() })
			stalled <- struct{}{}
			return c, nil
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	c, err := NewCanal(cfg)
	require.NoError(t, err)

	stall.Store(true)
	run := make(chan error, 1)
	go func() { run <- c.RunFrom(mysql.Position{Name: "binlog.000001", Pos: 4}) }()
	<-stalled
	c.Close()
	select {
	case err := <-run:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run does not return")
	}
}
