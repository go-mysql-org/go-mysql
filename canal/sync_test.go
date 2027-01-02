package canal

import (
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	perrors "github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
)

func TestGetShowBinaryLogQuery(t *testing.T) {
	tests := []struct {
		flavor        string
		serverVersion string
		expected      string
	}{
		{flavor: "mariadb", serverVersion: "10.5.2", expected: "SHOW BINLOG STATUS"},
		{flavor: "mariadb", serverVersion: "10.6.0", expected: "SHOW BINLOG STATUS"},
		{flavor: "mariadb", serverVersion: "10.4.0", expected: "SHOW MASTER STATUS"},
		{flavor: "mysql", serverVersion: "8.4.0", expected: "SHOW BINARY LOG STATUS"},
		{flavor: "mysql", serverVersion: "8.4.1", expected: "SHOW BINARY LOG STATUS"},
		{flavor: "mysql", serverVersion: "8.0.33", expected: "SHOW MASTER STATUS"},
		{flavor: "mysql", serverVersion: "5.7.41", expected: "SHOW MASTER STATUS"},
		{flavor: "other", serverVersion: "1.0.0", expected: "SHOW MASTER STATUS"},
	}

	for _, tt := range tests {
		t.Run(tt.flavor+"_"+tt.serverVersion, func(t *testing.T) {
			got := getShowBinaryLogQuery(tt.flavor, tt.serverVersion)
			require.Equal(t, tt.expected, got)
		})
	}
}

func TestReplicationDelay(t *testing.T) {
	const day = 24 * 60 * 60
	yesterday := uint32(time.Now().Unix()) - day
	tests := []struct {
		eventType replication.EventType
		timestamp uint32
		delay     uint32
	}{
		{replication.XID_EVENT, yesterday, day},
		// These aren't changes, so the delay stays at 5.
		{replication.HEARTBEAT_EVENT, 0, 5},
		{replication.HEARTBEAT_LOG_EVENT_V2, 0, 5},
		{replication.ROTATE_EVENT, 0, 5},
		{replication.ROTATE_EVENT, yesterday, 5},
		{replication.STOP_EVENT, yesterday, 5},
		{replication.FORMAT_DESCRIPTION_EVENT, yesterday, 5},
		{replication.PREVIOUS_GTIDS_EVENT, yesterday, 5},
		{replication.MARIADB_GTID_LIST_EVENT, 0, 5},
		{replication.MARIADB_GTID_LIST_EVENT, yesterday, 5},
		{replication.MARIADB_BINLOG_CHECKPOINT_EVENT, yesterday, 5},
		{replication.MARIADB_START_ENCRYPTION_EVENT, yesterday, 5},
	}

	for _, tt := range tests {
		t.Run(tt.eventType.String(), func(t *testing.T) {
			c := &Canal{}
			c.delay.Store(5)
			c.updateReplicationDelay(&replication.BinlogEvent{Header: &replication.EventHeader{
				EventType: tt.eventType,
				Timestamp: tt.timestamp,
			}})
			require.InDelta(t, tt.delay, c.GetDelay(), 2)
		})
	}
}

type rowsQueryRecorder struct {
	DummyEventHandler
	queries []string
}

func (h *rowsQueryRecorder) OnRowsQueryEvent(e *replication.RowsQueryEvent) error {
	h.queries = append(h.queries, string(e.Query))
	return nil
}

func TestHandleEventRowsQuery(t *testing.T) {
	query := "/* app:42 */ INSERT INTO test.t (id) VALUES (1)"
	tests := []struct {
		name  string
		event replication.Event
	}{
		{name: "mysql_rows_query", event: &replication.RowsQueryEvent{Query: []byte(query)}},
		{name: "mariadb_annotate_rows", event: &replication.MariadbAnnotateRowsEvent{Query: []byte(query)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &rowsQueryRecorder{}
			c := &Canal{master: &masterInfo{}, eventHandler: h}
			err := c.handleEvent(&replication.BinlogEvent{Header: &replication.EventHeader{}, Event: tt.event})
			require.NoError(t, err)
			require.Equal(t, []string{query}, h.queries)
		})
	}
}

type unparsedQueryRecorder struct {
	DummyEventHandler
	queries  []string
	nextPos  mysql.Position
	parseErr error
	ddls     []string
	err      error
}

func (h *unparsedQueryRecorder) OnUnparsedQuery(_ *replication.EventHeader, nextPos mysql.Position, e *replication.QueryEvent, parseErr error) error {
	h.queries = append(h.queries, string(e.Query))
	h.nextPos = nextPos
	h.parseErr = parseErr
	return h.err
}

func (h *unparsedQueryRecorder) OnDDL(_ *replication.EventHeader, _ mysql.Position, e *replication.QueryEvent) error {
	h.ddls = append(h.ddls, string(e.Query))
	return nil
}

func newQueryEventCanal(h EventHandler) *Canal {
	logger := slog.New(slog.DiscardHandler)
	return &Canal{
		cfg:          &Config{Logger: logger},
		master:       &masterInfo{pos: mysql.Position{Name: "mysql-bin.000001", Pos: 4}, logger: logger},
		parser:       parser.New(),
		eventHandler: h,
	}
}

func queryEvent(query string, logPos uint32) *replication.BinlogEvent {
	return &replication.BinlogEvent{
		Header: &replication.EventHeader{LogPos: logPos},
		Event:  &replication.QueryEvent{Schema: []byte("test"), Query: []byte(query)},
	}
}

// The parser does not support spatial column types.
const unparsableDDL = "ALTER TABLE t ADD COLUMN g POINT"

func TestHandleEventUnparsedQuery(t *testing.T) {
	h := &unparsedQueryRecorder{}
	c := newQueryEventCanal(h)

	err := c.handleEvent(queryEvent(unparsableDDL, 120))
	require.NoError(t, err)
	require.Equal(t, []string{unparsableDDL}, h.queries)
	require.Equal(t, mysql.Position{Name: "mysql-bin.000001", Pos: 120}, h.nextPos)
	require.Error(t, h.parseErr)
	require.Empty(t, h.ddls)
}

func TestHandleEventUnparsedQueryError(t *testing.T) {
	handlerErr := errors.New("handler failed")
	h := &unparsedQueryRecorder{err: handlerErr}
	c := newQueryEventCanal(h)

	err := c.handleEvent(queryEvent(unparsableDDL, 120))
	require.ErrorIs(t, err, handlerErr)
}

func TestHandleEventUnparsedQueryWithoutHandler(t *testing.T) {
	c := newQueryEventCanal(&DummyEventHandler{})

	err := c.handleEvent(queryEvent(unparsableDDL, 120))
	require.NoError(t, err)
}

func TestHandleEventParsedQuerySkipsUnparsedHandler(t *testing.T) {
	h := &unparsedQueryRecorder{}
	c := newQueryEventCanal(h)
	query := "ALTER TABLE t ADD COLUMN c INT"

	err := c.handleEvent(queryEvent(query, 120))
	require.NoError(t, err)
	require.Equal(t, []string{query}, h.ddls)
	require.Empty(t, h.queries)
}

// tableChangedRecorder lets a test choose what OnTableChanged returns.
type tableChangedRecorder struct {
	DummyEventHandler
	tableErr error
	changed  []string
	ddls     []string
	synced   []mysql.Position
}

func (h *tableChangedRecorder) OnTableChanged(_ *replication.EventHeader, db, table string) error {
	h.changed = append(h.changed, db+"."+table)
	return h.tableErr
}

func (h *tableChangedRecorder) OnDDL(_ *replication.EventHeader, _ mysql.Position, e *replication.QueryEvent) error {
	h.ddls = append(h.ddls, string(e.Query))
	return nil
}

func (h *tableChangedRecorder) OnPosSynced(_ *replication.EventHeader, pos mysql.Position, _ mysql.GTIDSet, _ bool) error {
	h.synced = append(h.synced, pos)
	return nil
}

// A handler that refreshes its own metadata in OnTableChanged gets ErrTableNotExist
// after a DROP TABLE. Canal must ignore it and keep syncing.
func TestHandleEventTableChangedIgnoresTableNotExist(t *testing.T) {
	tests := []struct {
		name       string
		handlerErr error
	}{
		{name: "plain", handlerErr: schema.ErrTableNotExist},
		{name: "annotated", handlerErr: perrors.Annotate(schema.ErrTableNotExist, "refresh table meta")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			drop := "DROP TABLE a, b"
			create := "CREATE TABLE a (id INT)"
			posDrop := mysql.Position{Name: "mysql-bin.000001", Pos: 120}
			posCreate := mysql.Position{Name: "mysql-bin.000001", Pos: 200}

			h := &tableChangedRecorder{tableErr: tt.handlerErr}
			c := newQueryEventCanal(h)
			c.tables = map[string]*schema.Table{
				"test.a": {Schema: "test", Name: "a"},
				"test.b": {Schema: "test", Name: "b"},
			}

			// The error of the first table must not stop the second one,
			// nor OnDDL and the position save.
			require.NoError(t, c.handleEvent(queryEvent(drop, 120)))
			require.Equal(t, []string{"test.a", "test.b"}, h.changed)
			require.Empty(t, c.tables)
			require.Equal(t, []string{drop}, h.ddls)
			require.Equal(t, posDrop, c.master.Position())

			// The table is created again and canal keeps going.
			h.tableErr = nil
			require.NoError(t, c.handleEvent(queryEvent(create, 200)))
			require.Equal(t, []string{"test.a", "test.b", "test.a"}, h.changed)
			require.Equal(t, []string{drop, create}, h.ddls)
			require.Equal(t, []mysql.Position{posDrop, posCreate}, h.synced)
			require.Equal(t, posCreate, c.master.Position())
		})
	}
}

// Only ErrTableNotExist is ignored, other errors from OnTableChanged still stop canal.
func TestHandleEventTableChangedOtherErrorStops(t *testing.T) {
	handlerErr := errors.New("handler failed")
	h := &tableChangedRecorder{tableErr: handlerErr}
	c := newQueryEventCanal(h)
	start := c.master.Position()

	err := c.handleEvent(queryEvent("DROP TABLE a", 120))
	require.ErrorIs(t, err, handlerErr)
	require.Empty(t, h.ddls)
	require.Empty(t, h.synced)
	require.Equal(t, start, c.master.Position())
}

type gtidRecorder struct {
	DummyEventHandler
	gtids []string
}

func (h *gtidRecorder) OnGTID(_ *replication.EventHeader, e mysql.BinlogGTIDEvent) error {
	set, err := e.GTIDNext()
	if err != nil {
		return err
	}
	h.gtids = append(h.gtids, set.String())
	return nil
}

func TestHandleEventGTID(t *testing.T) {
	sid := uuid.MustParse("5aa72a7f-44a8-11ea-947f-0242ac190002")
	tests := []struct {
		name     string
		event    replication.Event
		expected string
	}{
		{
			name:     "untagged",
			event:    &replication.GTIDEvent{SID: sid[:], GNO: 5},
			expected: "5aa72a7f-44a8-11ea-947f-0242ac190002:5",
		},
		{
			name: "tagged",
			event: &replication.GtidTaggedLogEvent{
				GTIDEvent: replication.GTIDEvent{SID: sid[:], Tag: mysql.NewTag("t1"), GNO: 5},
			},
			expected: "5aa72a7f-44a8-11ea-947f-0242ac190002:t1:5",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &gtidRecorder{}
			c := &Canal{master: &masterInfo{}, eventHandler: h}
			err := c.handleEvent(&replication.BinlogEvent{Header: &replication.EventHeader{}, Event: tt.event})
			require.NoError(t, err)
			require.Equal(t, []string{tt.expected}, h.gtids)
		})
	}
}

// A DDL statement keeps the letter case it was written with, which can be another
// one than in the rows events.
func TestHandleEventDDLClearsTableCache(t *testing.T) {
	tests := []struct {
		name            string
		ignoreTableCase bool
		query           string
		cleared         bool
	}{
		{name: "same_case", query: "ALTER TABLE cities DROP COLUMN email", cleared: true},
		{name: "other_case_is_another_table", query: "ALTER TABLE Cities DROP COLUMN email", cleared: false},
		{name: "ignore_table_case", ignoreTableCase: true, query: "ALTER TABLE Cities DROP COLUMN email", cleared: true},
		{name: "ignore_database_case", ignoreTableCase: true, query: "ALTER TABLE Test.cities DROP COLUMN email", cleared: true},
		{name: "ignore_case_not_ascii", ignoreTableCase: true, query: "ALTER TABLE CİTİES DROP COLUMN email", cleared: true},
		{name: "ignore_case_other_table", ignoreTableCase: true, query: "ALTER TABLE Cities2 DROP COLUMN email", cleared: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newQueryEventCanal(&DummyEventHandler{})
			c.cfg.DiscardNoMetaRowEvent = true
			c.ignoreTableCase = tt.ignoreTableCase
			c.tables = map[string]*schema.Table{"test.cities": {Schema: "test", Name: "cities"}}
			c.errorTablesGetTime = map[string]time.Time{"test.cities": time.Now()}

			require.NoError(t, c.handleEvent(queryEvent(tt.query, 120)))
			if tt.cleared {
				require.Empty(t, c.tables)
				require.Empty(t, c.errorTablesGetTime)
			} else {
				require.Contains(t, c.tables, "test.cities")
				require.Contains(t, c.errorTablesGetTime, "test.cities")
			}
		})
	}
}

func TestHandleEventUnparsedQueryClearsTableCache(t *testing.T) {
	tests := []struct {
		name    string
		query   string
		cleared bool
	}{
		{name: "alter", query: "ALTER TABLE cities ADD COLUMN g POINT FIRST", cleared: true},
		{name: "database", query: "alter table test.cities add column g point first", cleared: true},
		{name: "backticks", query: "ALTER TABLE `test` . `cities` ADD COLUMN g POINT FIRST", cleared: true},
		{name: "ansi_quotes", query: `ALTER TABLE "test"."cities" ADD COLUMN g INT FIRST`, cleared: true},
		{name: "no_space", query: "ALTER TABLE`cities` ADD COLUMN g POINT FIRST", cleared: true},
		{name: "no_space_if_exists", query: "ALTER TABLE IF EXISTS`cities` ADD COLUMN g POINT FIRST", cleared: true},
		{name: "comments", query: "/* a */ -- b\n--\n# c\nALTER /* d */ TABLE test./**/cities ADD COLUMN g POINT FIRST", cleared: true},
		{name: "executable_comment", query: "/*!50100 ALTER TABLE cities ADD COLUMN g POINT FIRST */", cleared: true},
		{name: "mariadb_if_exists", query: "ALTER TABLE IF EXISTS cities ADD COLUMN i INT FIRST", cleared: true},
		{name: "mariadb_online", query: "ALTER ONLINE TABLE cities ADD COLUMN i INT FIRST", cleared: true},
		{name: "mariadb_or_replace", query: "CREATE OR REPLACE TABLE cities(id INT)", cleared: true},
		{name: "mariadb_set_statement", query: "SET STATEMENT lock_wait_timeout=1 FOR ALTER TABLE cities ADD COLUMN i INT FIRST", cleared: true},
		{name: "other_table", query: "ALTER TABLE towns ADD COLUMN g POINT AFTER cities", cleared: false},
		{name: "longer_name", query: "ALTER TABLE cities2 ADD COLUMN g POINT FIRST", cleared: false},
		{name: "other_database", query: "ALTER TABLE prod.cities ADD COLUMN g POINT FIRST", cleared: false},
		{name: "trigger", query: "CREATE TRIGGER trg BEFORE INSERT ON cities FOR EACH ROW SET NEW.id = 1", cleared: false},
		{name: "procedure", query: "/* a */ CREATE PROCEDURE p() /* b */ ALTER TABLE cities ADD COLUMN i INT FIRST", cleared: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &unparsedQueryRecorder{}
			c := newQueryEventCanal(h)
			c.cfg.DiscardNoMetaRowEvent = true
			c.tables = map[string]*schema.Table{"test.cities": {Schema: "test", Name: "cities"}}
			c.errorTablesGetTime = map[string]time.Time{"test.cities": time.Now()}

			require.NoError(t, c.handleEvent(queryEvent(tt.query, 120)))
			require.Equal(t, []string{tt.query}, h.queries)
			if tt.cleared {
				require.Empty(t, c.tables)
				require.Empty(t, c.errorTablesGetTime)
			} else {
				require.Contains(t, c.tables, "test.cities")
				require.Contains(t, c.errorTablesGetTime, "test.cities")
			}
		})
	}
}

func TestFindAlteredTableQuotedName(t *testing.T) {
	db, table, ok := findAlteredTable("ALTER TABLE `a.b`.`c``d \"é # -- /*` ADD COLUMN g POINT")
	require.True(t, ok)
	require.Equal(t, "a.b", db)
	require.Equal(t, "c`d \"é # -- /*", table)
}

// The names can come from a DDL statement, for example in OnTableChanged.
func TestSetTableCache(t *testing.T) {
	for _, ignoreTableCase := range []bool{false, true} {
		t.Run(fmt.Sprintf("ignore_case_%t", ignoreTableCase), func(t *testing.T) {
			c := newQueryEventCanal(&DummyEventHandler{})
			c.cfg.DiscardNoMetaRowEvent = true
			c.ignoreTableCase = ignoreTableCase
			c.tables = map[string]*schema.Table{}
			c.errorTablesGetTime = map[string]time.Time{"test.cities": time.Now(), "Test.Cities": time.Now()}

			table := &schema.Table{Schema: "Test", Name: "Cities"}
			c.SetTableCache([]byte("Test"), []byte("Cities"), table)

			got, err := c.GetTable("Test", "Cities")
			require.NoError(t, err)
			require.Same(t, table, got)

			// The rows events have the names in lowercase if the case is ignored.
			got, err = c.GetTable("test", "cities")
			if !ignoreTableCase {
				require.ErrorIs(t, err, schema.ErrMissingTableMeta)
				return
			}
			require.NoError(t, err)
			require.Same(t, table, got)
			require.Empty(t, c.errorTablesGetTime)
		})
	}
}
