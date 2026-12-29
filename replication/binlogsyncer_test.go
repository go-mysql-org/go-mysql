package replication

import (
	"bytes"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/packet"
)

func TestLocalHostname(t *testing.T) {
	b := BinlogSyncer{
		cfg: BinlogSyncerConfig{
			Localhost: "foobar",
		},
	}

	require.Equal(t, "foobar", b.localHostname())
}

func TestLocalHostname_long(t *testing.T) {
	b := BinlogSyncer{
		cfg: BinlogSyncerConfig{
			Localhost: strings.Repeat("x", 255),
		},
	}

	require.Equal(t, 255, len(b.localHostname()))
}

func TestLocalHostname_toolong(t *testing.T) {
	b := BinlogSyncer{
		cfg: BinlogSyncerConfig{
			Localhost: strings.Repeat("x", 300),
		},
	}

	require.Equal(t, 255, len(b.localHostname()))
}

func TestLocalHostname_os(t *testing.T) {
	b := BinlogSyncer{
		cfg: BinlogSyncerConfig{
			Localhost: "",
		},
	}

	h, _ := os.Hostname()
	require.Equal(t, h, b.localHostname())
}

// deadlinelessConn mimics the net.Conn surface of an ssh tunneled channel:
// Read blocks until Close, and SetReadDeadline refuses with an error rather
// than interrupting the parked Read.
type deadlinelessConn struct {
	closeOnce sync.Once
	closed    chan struct{}
}

func newDeadlinelessConn() *deadlinelessConn {
	return &deadlinelessConn{closed: make(chan struct{})}
}

func (c *deadlinelessConn) Read(b []byte) (int, error) {
	<-c.closed
	return 0, io.EOF
}

func (c *deadlinelessConn) Write(b []byte) (int, error) { return len(b), nil }

func (c *deadlinelessConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (*deadlinelessConn) LocalAddr() net.Addr         { return &net.TCPAddr{} }
func (*deadlinelessConn) RemoteAddr() net.Addr        { return &net.TCPAddr{} }
func (*deadlinelessConn) SetDeadline(time.Time) error { return errors.New("deadline not supported") }

func (*deadlinelessConn) SetReadDeadline(time.Time) error {
	return errors.New("deadline not supported")
}

func (*deadlinelessConn) SetWriteDeadline(time.Time) error {
	return errors.New("deadline not supported")
}

// TestCloseUnblocksWhenSetReadDeadlineFails exercises the deadlock path where
// SetReadDeadline cannot unblock the binlog reader (e.g. ssh tunnel) and KILL
// also fails to reach the server (thread already reaped). Under the previous
// behaviour close() parked indefinitely on wg.Wait.
func TestCloseUnblocksWhenSetReadDeadlineFails(t *testing.T) {
	b := NewBinlogSyncer(BinlogSyncerConfig{ServerID: 1})

	fake := newDeadlinelessConn()
	b.c = &client.Conn{Conn: packet.NewConn(fake)}
	b.running = true

	// Mimic onStream's parked ReadPacket: block until the underlying conn is
	// closed, then honour ctx cancellation before signalling wg.Done.
	b.wg.Go(func() {
		_, _ = b.c.ReadPacket()
		<-b.ctx.Done()
	})

	done := make(chan struct{})
	go func() {
		b.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung when SetReadDeadline refused a deadline")
	}
}

// TestCloseDuringRetrySync checks that Close does not deadlock with a stream
// that calls retrySync while Close waits for it, and that neither retrySync nor
// StartSyncGTID changes the GTID state of the stream then.
func TestCloseDuringRetrySync(t *testing.T) {
	var buf bytes.Buffer
	b := NewBinlogSyncer(BinlogSyncerConfig{
		ServerID: 1,
		Logger:   slog.New(slog.NewTextHandler(&buf, nil)),
	})
	gset, err := mysql.ParseMysqlGTIDSet("de278ad0-2106-11e4-9f8e-6edd0ca20947:1-2")
	require.NoError(t, err)
	prevEvent := &GTIDEvent{}
	b.running = true
	b.prevGset, b.currGset, b.prevMySQLGTIDEvent = gset, gset, prevEvent

	// Mimic an onStream that has not noticed yet that Close canceled the syncer.
	var ended atomic.Bool
	b.wg.Go(func() {
		<-b.ctx.Done()
		assert.Equal(t, ErrSyncClosed, b.retrySync())
		_, err := b.StartSyncGTID(&mysql.MysqlGTIDSet{})
		assert.Equal(t, ErrSyncClosed, err)
		assert.Same(t, gset, b.prevGset)
		assert.Same(t, gset, b.currGset)
		assert.Same(t, prevEvent, b.prevMySQLGTIDEvent)

		time.Sleep(50 * time.Millisecond) // let a Close that does not wait return
		ended.Store(true)
	})

	closed := make(chan bool, 2)
	for range cap(closed) {
		go func() {
			b.Close()
			closed <- ended.Load()
		}()
	}
	for range cap(closed) {
		select {
		case ok := <-closed:
			require.True(t, ok, "Close returned before the stream ended")
		case <-time.After(5 * time.Second):
			t.Fatal("Close hangs")
		}
	}
	require.Equal(t, 1, strings.Count(buf.String(), "syncer is closing"))
}

// TestHandleEventAndACKPayloadInnerGSet verifies XID/Query events decoded from
// a compressed transaction payload get the current GTID set attached, same as
// their uncompressed counterparts, so consumers (eg canal) can checkpoint GTID
// progress
func TestHandleEventAndACKPayloadInnerGSet(t *testing.T) {
	b := NewBinlogSyncer(BinlogSyncerConfig{ServerID: 1})
	defer b.Close()

	gset, err := mysql.ParseGTIDSet(mysql.MySQLFlavor, "de278ad0-2106-11e4-9f8e-6edd0ca20947:1-2")
	require.NoError(t, err)
	b.currGset = gset

	innerQuery := &BinlogEvent{Header: &EventHeader{EventType: QUERY_EVENT}, Event: &QueryEvent{}}
	innerXID := &BinlogEvent{Header: &EventHeader{EventType: XID_EVENT}, Event: &XIDEvent{}}
	ev := &BinlogEvent{
		Header: &EventHeader{EventType: TRANSACTION_PAYLOAD_EVENT, LogPos: 5000, EventSize: 1200},
		Event:  &TransactionPayloadEvent{Events: []*BinlogEvent{innerQuery, innerXID}},
	}

	require.NoError(t, b.handleEventAndACK(NewBinlogStreamer(), ev, false))
	require.Equal(t, gset.String(), innerQuery.Event.(*QueryEvent).GSet.String())
	require.Equal(t, gset.String(), innerXID.Event.(*XIDEvent).GSet.String())
}

// TestHandleEventAndACKTaggedGTIDResumeSet verifies that prevGset, the set
// retrySync resumes from, keeps the tag of the previous transaction when the
// next GTID event is untagged.
func TestHandleEventAndACKTaggedGTIDResumeSet(t *testing.T) {
	const sid = "de278ad0-2106-11e4-9f8e-6edd0ca20947"
	u := uuid.MustParse(sid)
	untagged := func(gno int64) *BinlogEvent {
		return &BinlogEvent{
			Header: &EventHeader{EventType: GTID_EVENT},
			Event:  &GTIDEvent{SID: u[:], GNO: gno},
		}
	}
	tagged := func(tag string, gno int64) *BinlogEvent {
		return &BinlogEvent{
			Header: &EventHeader{EventType: GTID_TAGGED_LOG_EVENT},
			Event:  &GtidTaggedLogEvent{GTIDEvent: GTIDEvent{SID: u[:], Tag: mysql.NewTag(tag), GNO: gno}},
		}
	}

	tests := []struct {
		name     string
		events   []*BinlogEvent
		wantPrev string // the resume set after the last event
	}{
		{
			name:     "tagged then untagged",
			events:   []*BinlogEvent{tagged("t1", 5), untagged(4)},
			wantPrev: sid + ":1-3:t1:5",
		},
		{
			name:     "mixed",
			events:   []*BinlogEvent{tagged("t1", 7), untagged(4), tagged("t1", 8), untagged(5), untagged(6)},
			wantPrev: sid + ":1-5:t1:7-8",
		},
		{
			name:     "untagged then tagged",
			events:   []*BinlogEvent{untagged(4), tagged("t1", 1)},
			wantPrev: sid + ":1-4",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := NewBinlogSyncer(BinlogSyncerConfig{ServerID: 1})
			defer b.Close()

			gset, err := mysql.ParseMysqlGTIDSet(sid + ":1-3")
			require.NoError(t, err)
			b.prevGset = gset

			for _, ev := range tt.events {
				require.NoError(t, b.handleEventAndACK(NewBinlogStreamer(), ev, false))
			}
			require.Equal(t, tt.wantPrev, b.prevGset.String())
		})
	}
}

// TestHandleEventAndACKRotateLogDedup verifies the artificial rotate event the
// server sends right after the real one at each rotation does not produce a
// second "rotate to next binlog" log line.
func TestHandleEventAndACKRotateLogDedup(t *testing.T) {
	var buf bytes.Buffer
	b := NewBinlogSyncer(BinlogSyncerConfig{
		ServerID: 1,
		Logger:   slog.New(slog.NewTextHandler(&buf, nil)),
	})
	defer b.Close()

	rotate := func(logPos uint32, flags uint16, name string) *BinlogEvent {
		return &BinlogEvent{
			Header: &EventHeader{EventType: ROTATE_EVENT, LogPos: logPos, Flags: flags},
			Event:  &RotateEvent{NextLogName: []byte(name), Position: 4},
		}
	}

	s := NewBinlogStreamer()
	// Artificial rotate sent at dump start.
	require.NoError(t, b.handleEventAndACK(s, rotate(0, LOG_EVENT_ARTIFICIAL_F, "mysql-bin.000001"), false))
	// Real rotate at the end of the old file, then the artificial duplicate.
	require.NoError(t, b.handleEventAndACK(s, rotate(1234, 0, "mysql-bin.000002"), false))
	require.NoError(t, b.handleEventAndACK(s, rotate(0, LOG_EVENT_ARTIFICIAL_F, "mysql-bin.000002"), false))

	require.Equal(t, mysql.Position{Name: "mysql-bin.000002", Pos: 4}, b.GetNextPosition())
	require.Equal(t, 2, strings.Count(buf.String(), "rotate to next binlog"))
}

func TestBinlogSyncerConfigLogsAsJSON(t *testing.T) {
	var buf bytes.Buffer

	cfg := BinlogSyncerConfig{
		ServerID:                       100,
		Host:                           "127.0.0.1",
		Port:                           3306,
		User:                           "root",
		Password:                       "hunter2",
		Logger:                         slog.New(slog.NewJSONHandler(&buf, nil)),
		TLSConfig:                      &tls.Config{},
		Option:                         func(*client.Conn) error { return nil },
		Dialer:                         (&net.Dialer{}).DialContext,
		RowsEventDecodeFunc:            func(*RowsEvent, []byte) error { return nil },
		TableMapOptionalMetaDecodeFunc: func([]byte) error { return nil },
		SynchronousEventHandler:        NewBackupEventHandler(nil),
	}
	NewBinlogSyncer(cfg).Close()

	require.NotContains(t, buf.String(), "!ERROR")
	require.NotContains(t, buf.String(), "hunter2")
	require.Contains(t, buf.String(), `"ServerID":100`)
	require.Contains(t, buf.String(), `"Port":3306`)
}
