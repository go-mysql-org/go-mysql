package replication

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/test_util"
	"github.com/go-mysql-org/go-mysql/utils"
)

var testOutputLogs = flag.Bool("out", false, "output binlog event")

type testSyncerSuite struct {
	suite.Suite
	b *BinlogSyncer
	c *client.Conn

	wg sync.WaitGroup

	flavor string
}

func TestSyncerSuite(t *testing.T) {
	suite.Run(t, new(testSyncerSuite))
}

func (t *testSyncerSuite) TearDownTest() {
	if t.b != nil {
		t.b.Close()
		t.b = nil
	}

	if t.c != nil {
		t.c.Close()
		t.c = nil
	}
}

func (t *testSyncerSuite) testExecute(query string) {
	_, err := t.c.Execute(query)
	require.NoError(t.T(), err)
}

func (t *testSyncerSuite) testSync(s *BinlogStreamer) {
	t.wg.Go(func() {
		if s == nil {
			return
		}

		for {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			e, err := s.GetEvent(ctx)
			cancel()

			if err == context.DeadlineExceeded {
				return
			}

			require.NoError(t.T(), err)

			if *testOutputLogs {
				e.Dump(os.Stdout)
				os.Stdout.Sync()
			}
		}
	})

	// use mixed format
	t.testExecute("SET SESSION binlog_format = 'MIXED'")

	str := `DROP TABLE IF EXISTS test_replication`
	t.testExecute(str)

	str = `CREATE TABLE test_replication (
			id BIGINT(64) UNSIGNED  NOT NULL AUTO_INCREMENT,
			str VARCHAR(256),
			f FLOAT,
			d DOUBLE,
			de DECIMAL(10,2),
			i INT,
			bi BIGINT,
			e enum ("e1", "e2"),
			b BIT(8),
			y YEAR,
			da DATE,
			ts TIMESTAMP,
			dt DATETIME,
			tm TIME,
			t TEXT,
			bb BLOB,
			se SET('a', 'b', 'c'),
			PRIMARY KEY (id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8`

	t.testExecute(str)

	// use row format
	t.testExecute("SET SESSION binlog_format = 'ROW'")

	t.testExecute(`INSERT INTO test_replication (str, f, i, e, b, y, da, ts, dt, tm, de, t, bb, se)
		VALUES ("3", -3.14, 10, "e1", 0b0011, 1985,
		"2012-05-07", "2012-05-07 14:01:01", "2012-05-07 14:01:01",
		"14:01:01", -45363.64, "abc", "12345", "a,b")`)

	if t.flavor == mysql.MySQLFlavor {
		t.testExecute("SET SESSION binlog_row_image = 'MINIMAL'")

		if eq, err := t.c.CompareServerVersion("8.0.0"); (err == nil) && (eq >= 0) {
			t.testExecute("SET SESSION binlog_row_value_options = 'PARTIAL_JSON'")
		}

		const id = 100
		t.testExecute(fmt.Sprintf(`INSERT INTO test_replication (id, str, f, i, bb, de) VALUES (%d, "4", -3.14, 100, "abc", -45635.64)`, id))
		t.testExecute(fmt.Sprintf(`UPDATE test_replication SET f = -12.14, de = 555.34 WHERE id = %d`, id))
		t.testExecute(fmt.Sprintf(`DELETE FROM test_replication WHERE id = %d`, id))
	}

	// check whether we can create the table including the json field
	str = `DROP TABLE IF EXISTS test_json`
	t.testExecute(str)

	str = `CREATE TABLE test_json (
			id BIGINT(64) UNSIGNED  NOT NULL AUTO_INCREMENT,
			c1 JSON,
			c2 DECIMAL(10, 0),
			PRIMARY KEY (id)
			) ENGINE=InnoDB`

	if _, err := t.c.Execute(str); err == nil {
		t.testExecute(`INSERT INTO test_json (c2) VALUES (1)`)
		t.testExecute(`INSERT INTO test_json (c1, c2) VALUES ('{"key1": "value1", "key2": "value2"}', 1)`)
	}

	t.testExecute("DROP TABLE IF EXISTS test_json_v2")

	str = `CREATE TABLE test_json_v2 (
			id INT, 
			c JSON,
			PRIMARY KEY (id)
			) ENGINE=InnoDB`

	if _, err := t.c.Execute(str); err == nil {
		tbls := []string{
			// Refer: https://github.com/shyiko/mysql-binlog-connector-java/blob/c8e81c879710dc19941d952f9031b0a98f8b7c02/src/test/java/com/github/shyiko/mysql/binlog/event/deserialization/json/JsonBinaryValueIntegrationTest.java#L84
			// License: https://github.com/shyiko/mysql-binlog-connector-java#license
			`INSERT INTO test_json_v2 VALUES (0, NULL)`,
			`INSERT INTO test_json_v2 VALUES (1, '{\"a\": 2}')`,
			`INSERT INTO test_json_v2 VALUES (2, '[1,2]')`,
			`INSERT INTO test_json_v2 VALUES (3, '{\"a\":\"b\", \"c\":\"d\",\"ab\":\"abc\", \"bc\": [\"x\", \"y\"]}')`,
			`INSERT INTO test_json_v2 VALUES (4, '[\"here\", [\"I\", \"am\"], \"!!!\"]')`,
			`INSERT INTO test_json_v2 VALUES (5, '\"scalar string\"')`,
			`INSERT INTO test_json_v2 VALUES (6, 'true')`,
			`INSERT INTO test_json_v2 VALUES (7, 'false')`,
			`INSERT INTO test_json_v2 VALUES (8, 'null')`,
			`INSERT INTO test_json_v2 VALUES (9, '-1')`,
			`INSERT INTO test_json_v2 VALUES (11, '32767')`,
			`INSERT INTO test_json_v2 VALUES (12, '32768')`,
			`INSERT INTO test_json_v2 VALUES (13, '-32768')`,
			`INSERT INTO test_json_v2 VALUES (14, '-32769')`,
			`INSERT INTO test_json_v2 VALUES (15, '2147483647')`,
			`INSERT INTO test_json_v2 VALUES (16, '2147483648')`,
			`INSERT INTO test_json_v2 VALUES (17, '-2147483648')`,
			`INSERT INTO test_json_v2 VALUES (18, '-2147483649')`,
			`INSERT INTO test_json_v2 VALUES (19, '18446744073709551615')`,
			`INSERT INTO test_json_v2 VALUES (20, '18446744073709551616')`,
			`INSERT INTO test_json_v2 VALUES (21, '3.14')`,
			`INSERT INTO test_json_v2 VALUES (22, '{}')`,
			`INSERT INTO test_json_v2 VALUES (23, '[]')`,
			`INSERT INTO test_json_v2 VALUES (29, CAST('[]' AS CHAR CHARACTER SET 'ascii'))`,
			`INSERT INTO test_json_v2 VALUES (100, CONCAT('{\"', REPEAT('a', 64 * 1024 - 1), '\":123}'))`,
		}
		if t.flavor == mysql.MySQLFlavor {
			tbls = append(tbls,
				`INSERT INTO test_json_v2 VALUES (10, CAST(CAST(1 AS UNSIGNED) AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (24, CAST(CAST('2015-01-15 23:24:25' AS DATETIME) AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (25, CAST(CAST('23:24:25' AS TIME) AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (125, CAST(CAST('23:24:25.12' AS TIME(3)) AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (225, CAST(CAST('23:24:25.0237' AS TIME(3)) AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (26, CAST(CAST('2015-01-15' AS DATE) AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (27, CAST(TIMESTAMP'2015-01-15 23:24:25' AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (127, CAST(TIMESTAMP'2015-01-15 23:24:25.12' AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (227, CAST(TIMESTAMP'2015-01-15 23:24:25.0237' AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (327, CAST(UNIX_TIMESTAMP('2015-01-15 23:24:25') AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (28, CAST(ST_GeomFromText('POINT(1 1)') AS JSON))`,
				// TODO: 30 and 31 are BIT type from JSON_TYPE, may support later.
				`INSERT INTO test_json_v2 VALUES (30, CAST(x'cafe' AS JSON))`,
				`INSERT INTO test_json_v2 VALUES (31, CAST(x'cafebabe' AS JSON))`,
			)
		}

		for _, query := range tbls {
			t.testExecute(query)
		}

		// "Partial Updates of JSON Values" from https://dev.mysql.com/doc/refman/8.0/en/json.html
		jsonOrig := `'{"a":"aaaaaaaaaaaaa", "c":"ccccccccccccccc", "ab":["abababababababa", "babababababab"]}'`
		tbls = []string{
			`ALTER TABLE test_json_v2 ADD COLUMN d JSON DEFAULT NULL, ADD COLUMN e JSON DEFAULT NULL`,
			`INSERT INTO test_json_v2 VALUES (101, ` + jsonOrig + `, ` + jsonOrig + `, ` + jsonOrig + `)`,
			`UPDATE test_json_v2 SET c = JSON_SET(c, '$.ab', '["ab_updatedccc"]') WHERE id = 101`,
			`UPDATE test_json_v2 SET d = JSON_SET(d, '$.ab', '["ab_updatedddd"]') WHERE id = 101`,
			`UPDATE test_json_v2 SET e = JSON_SET(e, '$.ab', '["ab_updatedeee"]') WHERE id = 101`,
			`UPDATE test_json_v2 SET d = JSON_SET(d, '$.ab', '["ab_ddd"]'), e = json_set(e, '$.ab', '["ab_eee"]') WHERE id = 101`,
			// ToDo(atercattus): add more tests with JSON_REPLACE() and JSON_REMOVE()
		}
		for _, query := range tbls {
			t.testExecute(query)
		}

		// If MySQL supports JSON, it must supports GEOMETRY.
		t.testExecute("DROP TABLE IF EXISTS test_geo")

		str = `CREATE TABLE test_geo (g GEOMETRY)`
		_, err = t.c.Execute(str)
		require.NoError(t.T(), err)

		tbls = []string{
			`INSERT INTO test_geo VALUES (POINT(1, 1))`,
			`INSERT INTO test_geo VALUES (LINESTRING(POINT(0,0), POINT(1,1), POINT(2,2)))`,
			// TODO: add more geometry tests
		}

		for _, query := range tbls {
			t.testExecute(query)
		}
	}

	str = `DROP TABLE IF EXISTS test_parse_time`
	t.testExecute(str)

	// Must allow zero time.
	t.testExecute(`SET sql_mode=''`)
	str = `CREATE TABLE test_parse_time (
			a1 DATETIME, 
			a2 DATETIME(3), 
			a3 DATETIME(6), 
			b1 TIMESTAMP, 
			b2 TIMESTAMP(3) , 
			b3 TIMESTAMP(6))`
	t.testExecute(str)

	t.testExecute(`INSERT INTO test_parse_time VALUES
		("2014-09-08 17:51:04.123456", "2014-09-08 17:51:04.123456", "2014-09-08 17:51:04.123456", 
		"2014-09-08 17:51:04.123456","2014-09-08 17:51:04.123456","2014-09-08 17:51:04.123456"),
		("0000-00-00 00:00:00.000000", "0000-00-00 00:00:00.000000", "0000-00-00 00:00:00.000000",
		"0000-00-00 00:00:00.000000", "0000-00-00 00:00:00.000000", "0000-00-00 00:00:00.000000"),
		("2014-09-08 17:51:04.000456", "2014-09-08 17:51:04.000456", "2014-09-08 17:51:04.000456", 
		"2014-09-08 17:51:04.000456","2014-09-08 17:51:04.000456","2014-09-08 17:51:04.000456")`)

	t.wg.Wait()
}

func (t *testSyncerSuite) setupTest(flavor string) {
	var port uint16 = 3306
	if test_util.ServerFlavor != "" {
		if flavor != test_util.ServerFlavor {
			t.T().Skipf("requires %s server", flavor)
		}

		configuredPort, err := strconv.ParseUint(*test_util.MysqlPort, 10, 16)
		require.NoError(t.T(), err)
		port = uint16(configuredPort)
	} else if flavor == mysql.MariaDBFlavor {
		port = 3316
	}

	t.flavor = flavor

	var err error
	if t.c != nil {
		t.c.Close()
	}

	t.c, err = client.Connect(fmt.Sprintf("%s:%d", *test_util.MysqlHost, port), "root", "", "")
	if err != nil {
		t.T().Skip(err.Error())
	}

	_, err = t.c.Execute("CREATE DATABASE IF NOT EXISTS test")
	require.NoError(t.T(), err)

	_, err = t.c.Execute("USE test")
	require.NoError(t.T(), err)

	if t.b != nil {
		t.b.Close()
	}

	cfg := BinlogSyncerConfig{
		ServerID:   100,
		Flavor:     flavor,
		Host:       *test_util.MysqlHost,
		Port:       port,
		User:       "root",
		Password:   "",
		UseDecimal: true,
	}

	t.b = NewBinlogSyncer(cfg)
}

// binlogPosition returns the current binlog file and position of the server.
func (t *testSyncerSuite) binlogPosition() mysql.Position {
	showBinlogStatus := "SHOW BINLOG STATUS"
	if t.flavor == mysql.MySQLFlavor {
		showBinlogStatus = "SHOW BINARY LOG STATUS"
		if eq, err := t.c.CompareServerVersion("8.4.0"); (err == nil) && (eq < 0) {
			showBinlogStatus = "SHOW MASTER STATUS"
		}
	} else if eq, err := t.c.CompareServerVersion("10.5.2"); (err == nil) && (eq < 0) {
		showBinlogStatus = "SHOW MASTER STATUS"
	}
	r, err := t.c.Execute(showBinlogStatus)
	require.NoError(t.T(), err)
	binFile, _ := r.GetString(0, 0)
	binPos, _ := r.GetInt(0, 1)

	return mysql.Position{Name: binFile, Pos: uint32(binPos)}
}

func (t *testSyncerSuite) testPositionSync() {
	showReplicas := "SHOW SLAVE HOSTS"
	if t.flavor == mysql.MySQLFlavor {
		showReplicas = "SHOW REPLICAS"
		if eq, err := t.c.CompareServerVersion("8.4.0"); (err == nil) && (eq < 0) {
			showReplicas = "SHOW SLAVE HOSTS"
		}
	}

	s, err := t.b.StartSync(t.binlogPosition())
	require.NoError(t.T(), err)

	r, err := t.c.Execute(showReplicas)
	require.NoError(t.T(), err)

	// List of replicas must not be empty
	require.Greater(t.T(), len(r.Values), 0)

	if t.flavor == mysql.MySQLFlavor {
		// Slave_UUID is empty for mysql 8.0.28+ (8.0.32 still broken)
		if eq, err := t.c.CompareServerVersion("8.0.28"); (err == nil) && (eq < 0) {
			// check we have set Slave_UUID
			slaveUUID, _ := r.GetString(0, 4)
			require.Len(t.T(), slaveUUID, 36)
		} else if err != nil {
			require.NoError(t.T(), err)
		}
	}

	// Test re-sync.
	time.Sleep(100 * time.Millisecond)
	_ = t.b.c.SetReadDeadline(utils.Now().Add(time.Millisecond))
	time.Sleep(100 * time.Millisecond)

	t.testSync(s)
}

func (t *testSyncerSuite) TestMysqlPositionSync() {
	t.setupTest(mysql.MySQLFlavor)
	t.testPositionSync()
}

func (t *testSyncerSuite) TestMysqlGTIDSync() {
	t.setupTest(mysql.MySQLFlavor)

	r, err := t.c.Execute("SELECT @@gtid_mode")
	require.NoError(t.T(), err)
	modeOn, _ := r.GetString(0, 0)
	if modeOn != "ON" {
		t.T().Skip("GTID mode is not ON")
	}

	r, err = t.c.Execute("SHOW GLOBAL VARIABLES LIKE 'SERVER_UUID'")
	require.NoError(t.T(), err)

	var masterUUID uuid.UUID
	if s, _ := r.GetString(0, 1); len(s) > 0 && s != "NONE" {
		masterUUID, err = uuid.Parse(s)
		require.NoError(t.T(), err)
	}

	set, _ := mysql.ParseMysqlGTIDSet(fmt.Sprintf("%s:%d-%d", masterUUID.String(), 1, 2))
	want := set.String()

	s, err := t.b.StartSyncGTID(set)
	require.NoError(t.T(), err)

	t.testSync(s)
	// Stop the syncer goroutine before reading the sets.
	t.b.Close()

	// The syncer advances its own copy and leaves the caller's set unchanged.
	require.NotEqual(t.T(), want, t.b.prevGset.String())
	require.Equal(t.T(), want, set.String())
}

func (t *testSyncerSuite) TestMariadbPositionSync() {
	t.setupTest(mysql.MariaDBFlavor)

	t.testPositionSync()
}

func (t *testSyncerSuite) TestMariadbGTIDSync() {
	t.setupTest(mysql.MariaDBFlavor)

	// get current master gtid binlog pos
	r, err := t.c.Execute("SELECT @@gtid_binlog_pos")
	require.NoError(t.T(), err)

	str, _ := r.GetString(0, 0)
	set, _ := mysql.ParseMariadbGTIDSet(str)

	s, err := t.b.StartSyncGTID(set)
	require.NoError(t.T(), err)

	t.testSync(s)
}

func (t *testSyncerSuite) TestMariadbAnnotateRows() {
	t.setupTest(mysql.MariaDBFlavor)
	t.b.cfg.DumpCommandFlag = BINLOG_SEND_ANNOTATE_ROWS_EVENT
	t.testPositionSync()
}

func (t *testSyncerSuite) TestMysqlSemiPositionSync() {
	t.setupTest(mysql.MySQLFlavor)

	t.b.cfg.SemiSyncEnabled = true

	t.testPositionSync()
}

func (t *testSyncerSuite) TestMysqlBinlogCodec() {
	t.setupTest(mysql.MySQLFlavor)

	resetBinaryLogs := "RESET BINARY LOGS AND GTIDS"
	if eq, err := t.c.CompareServerVersion("8.4.0"); (err == nil) && (eq < 0) {
		resetBinaryLogs = "RESET MASTER"
	}

	t.testExecute(resetBinaryLogs)

	var wg sync.WaitGroup
	wg.Add(1)
	defer wg.Wait()

	go func() {
		defer wg.Done()

		t.testSync(nil)

		t.testExecute("FLUSH LOGS")

		t.testSync(nil)
	}()

	binlogDir := "./var"

	os.RemoveAll(binlogDir)

	err := t.b.StartBackup(binlogDir, mysql.Position{Name: "", Pos: uint32(0)}, 2*time.Second)
	require.NoError(t.T(), err)

	p := NewBinlogParser()
	p.SetVerifyChecksum(true)

	f := func(e *BinlogEvent) error {
		if *testOutputLogs {
			e.Dump(os.Stdout)
			os.Stdout.Sync()
		}
		return nil
	}

	dir, err := os.Open(binlogDir)
	require.NoError(t.T(), err)
	defer dir.Close()

	files, err := dir.Readdirnames(-1)
	require.NoError(t.T(), err)

	for _, file := range files {
		err = p.ParseFile(path.Join(binlogDir, file), 0, f)
		require.NoError(t.T(), err)
	}
}

func (t *testSyncerSuite) TestMysqlReconnectKeepsOneDump() {
	t.setupTest(mysql.MySQLFlavor)
	t.testReconnectKeepsOneDump()
}

func (t *testSyncerSuite) TestMariadbReconnectKeepsOneDump() {
	t.setupTest(mysql.MariaDBFlavor)
	t.testReconnectKeepsOneDump()
}

// testReconnectKeepsOneDump checks that a syncer does not KILL its previous
// dump connection when it reconnects, and that the server ends that dump
// itself. MySQL 5.6 and later end an older dump with the same replica UUID,
// which each syncer keeps across reconnects, so two syncers with the same
// ServerID keep a dump each. MySQL 5.5 and MariaDB end an older dump with the
// same server_id, so there the syncers get distinct ServerIDs.
func (t *testSyncerSuite) testReconnectKeepsOneDump() {
	serverIDs := []uint32{201, 201}
	if eq, err := t.c.CompareServerVersion("5.6.0"); t.flavor == mysql.MariaDBFlavor || (err == nil && eq < 0) {
		serverIDs = []uint32{201, 202}
	}

	t.testExecute("DROP TABLE IF EXISTS test_reconnect")
	t.testExecute("CREATE TABLE test_reconnect (id INT PRIMARY KEY)")
	pos := t.binlogPosition()

	syncers := make([]*BinlogSyncer, len(serverIDs))
	streamers := make([]*BinlogStreamer, len(serverIDs))
	recorders := make([]*queryRecorder, len(serverIDs))
	seen := map[uint32]bool{} // every dump connection of the syncers
	for i, serverID := range serverIDs {
		recorders[i] = new(queryRecorder)
		cfg := t.b.cfg
		cfg.ServerID = serverID
		cfg.Dialer = recorders[i].dial
		syncers[i] = NewBinlogSyncer(cfg)
		t.T().Cleanup(syncers[i].Close)

		var err error
		streamers[i], err = syncers[i].StartSync(pos)
		require.NoError(t.T(), err)
		t.waitForStart(streamers[i])
		seen[dumpConnectionID(syncers[i])] = true
	}

	const reconnects = 3
	for range reconnects {
		current := forceReconnect(t.T(), syncers)
		for _, id := range current {
			seen[id] = true
		}
		// The server ends the previous dumps, so each syncer has one left.
		t.waitForDumps(seen, current)
	}

	for i, r := range recorders {
		require.Empty(t.T(), r.queriesWith("KILL"), "syncer %d", i)
		// One UUID per syncer, the same on every connection.
		uuids := r.queriesWith("SET @slave_uuid")
		require.Len(t.T(), uuids, reconnects+1, "syncer %d", i)
		for _, q := range uuids {
			require.Equal(t.T(), uuids[0], q, "syncer %d", i)
		}
	}
	require.NotEqual(t.T(), recorders[0].queriesWith("SET @slave_uuid")[0], recorders[1].queriesWith("SET @slave_uuid")[0])

	// Both syncers still stream.
	t.testExecute("SET SESSION binlog_format = 'ROW'")
	t.testExecute("INSERT INTO test_reconnect VALUES (1)")
	for i, s := range streamers {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		for {
			e, err := s.GetEvent(ctx)
			require.NoError(t.T(), err, "syncer %d", i)
			if r, ok := e.Event.(*RowsEvent); ok && string(r.Table.Table) == "test_reconnect" {
				break
			}
		}
		cancel()
	}
}

func (t *testSyncerSuite) TestMysqlCloseKillsLastDump() {
	t.setupTest(mysql.MySQLFlavor)
	t.testCloseKillsLastDump()
}

func (t *testSyncerSuite) TestMariadbCloseKillsLastDump() {
	t.setupTest(mysql.MariaDBFlavor)
	t.testCloseKillsLastDump()
}

// testCloseKillsLastDump checks that Close, reaching the server the dump is
// on, kills the dump connection. The cases where it must not are tested
// against a fake server in binlogsyncer_close_test.go.
func (t *testSyncerSuite) testCloseKillsLastDump() {
	rec := new(queryRecorder)
	cfg := t.b.cfg
	cfg.ServerID = 203
	cfg.Dialer = rec.dial
	b := NewBinlogSyncer(cfg)
	t.T().Cleanup(b.Close)

	s, err := b.StartSync(t.binlogPosition())
	require.NoError(t.T(), err)
	t.waitForStart(s)

	id := dumpConnectionID(b)
	b.Close()
	require.Len(t.T(), rec.queriesWith("KILL"), 1)
	require.Len(t.T(), rec.queriesWith(fmt.Sprintf("KILL %d", id)), 1)
	t.waitForDumps(map[uint32]bool{id: true}, nil)
}

// waitForStart waits for the first event of s: the dump has started, and the
// syncer knows the position to resume from.
func (t *testSyncerSuite) waitForStart(s *BinlogStreamer) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := s.GetEvent(ctx)
	require.NoError(t.T(), err)
}

// waitForDumps waits until, of the connections in seen, exactly those in want
// are dump connections on the server.
func (t *testSyncerSuite) waitForDumps(seen map[uint32]bool, want []uint32) {
	want = slices.Sorted(slices.Values(want))
	var got []uint32
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		r, err := t.c.Execute("SHOW PROCESSLIST")
		require.NoError(t.T(), err)
		got = got[:0]
		for i := range r.RowNumber() {
			id, err := r.GetUintByName(i, "Id")
			require.NoError(t.T(), err)
			command, err := r.GetStringByName(i, "Command")
			require.NoError(t.T(), err)
			if seen[uint32(id)] && strings.HasPrefix(command, "Binlog Dump") {
				got = append(got, uint32(id))
			}
		}
		slices.Sort(got)
		if slices.Equal(got, want) {
			return
		}
	}
	t.T().Fatalf("dump connections %v, want %v", got, want)
}

// dumpConnectionID returns the id of the syncer's current dump connection.
func dumpConnectionID(b *BinlogSyncer) uint32 {
	b.m.RLock()
	defer b.m.RUnlock()
	return b.lastConnectionID
}

// forceReconnect makes the next read of each syncer fail, so that it
// reconnects while the server still runs the dump of its old connection, and
// returns the ids of the new connections.
func forceReconnect(t *testing.T, syncers []*BinlogSyncer) []uint32 {
	old := make([]uint32, len(syncers))
	for i, b := range syncers {
		b.m.Lock()
		old[i] = b.lastConnectionID
		err := b.c.SetReadDeadline(time.Now())
		b.m.Unlock()
		require.NoError(t, err)
	}

	ids := make([]uint32, len(syncers))
	require.Eventually(t, func() bool {
		for i, b := range syncers {
			if ids[i] = dumpConnectionID(b); ids[i] == old[i] {
				return false
			}
		}
		return true
	}, 10*time.Second, 50*time.Millisecond)
	return ids
}

// queryRecorder records the statements a BinlogSyncer sends on the
// connections it opens through dial.
type queryRecorder struct {
	mu      sync.Mutex
	queries []string
}

func (r *queryRecorder) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return &recordingConn{Conn: conn, r: r}, nil
}

// queriesWith returns the recorded queries that contain s.
func (r *queryRecorder) queriesWith(s string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, q := range r.queries {
		if strings.Contains(q, s) {
			out = append(out, q)
		}
	}
	return out
}

// recordingConn records the payload of each COM_QUERY packet written to it:
// the statement, after the query attributes if the client sends them.
type recordingConn struct {
	net.Conn
	r   *queryRecorder
	buf []byte
}

func (c *recordingConn) Write(p []byte) (int, error) {
	c.buf = append(c.buf, p...)
	for len(c.buf) >= 4 {
		n := 4 + (int(c.buf[0]) | int(c.buf[1])<<8 | int(c.buf[2])<<16)
		if len(c.buf) < n {
			break
		}
		if n > 4 && c.buf[4] == mysql.COM_QUERY {
			c.r.mu.Lock()
			c.r.queries = append(c.r.queries, string(c.buf[5:n]))
			c.r.mu.Unlock()
		}
		c.buf = c.buf[n:]
	}
	return c.Conn.Write(p)
}
