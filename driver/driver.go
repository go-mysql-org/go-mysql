// This package implements database/sql/driver interface,
// so we can use go-mysql with database/sql
package driver

import (
	"context"
	"crypto/tls"
	"database/sql"
	sqldriver "database/sql/driver"
	goErrors "errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/utils"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser/charset"
)

var (
	_ sqldriver.Driver             = &driver{}
	_ sqldriver.DriverContext      = &driver{}
	_ sqldriver.Connector          = &Connector{}
	_ sqldriver.NamedValueChecker  = &Conn{}
	_ sqldriver.Validator          = &Conn{}
	_ sqldriver.Conn               = &Conn{}
	_ sqldriver.Pinger             = &Conn{}
	_ sqldriver.ConnBeginTx        = &Conn{}
	_ sqldriver.ConnPrepareContext = &Conn{}
	_ sqldriver.ExecerContext      = &Conn{}
	_ sqldriver.QueryerContext     = &Conn{}
	_ sqldriver.Stmt               = &stmt{}
	_ sqldriver.StmtExecContext    = &stmt{}
	_ sqldriver.StmtQueryContext   = &stmt{}

	_ sqldriver.RowsColumnTypeLength = &rows{}
)

var customTLSMutex sync.Mutex

// Map of dsn address (makes more sense than full dsn?) to tls Config
var (
	dsnRegex           = regexp.MustCompile("@[^@]+/[^@/]+")
	customTLSConfigMap = make(map[string]*tls.Config)
	options            = map[string]DriverOption{
		"compress":     CompressOption,
		"collation":    CollationOption,
		"readTimeout":  ReadTimeoutOption,
		"writeTimeout": WriteTimeoutOption,
	}

	// can be provided by clients to allow more control in handling Go and database
	// types beyond the default Value types allowed
	namedValueCheckers []CheckNamedValueFunc
)

type driver struct{}

// Connector implements [database/sql/driver.Connector] so it can be used with
// [database/sql.OpenDB] to avoid constructing a DSN string manually.
//
// Most configuration is provided via Params, using the same option keys as the
// standard DSN form:
//
//	[user[:password]@]addr[/db[?param=X]]
//
// Note: the legacy DSN form is still supported when using [ParseDSN], but it
// cannot carry URL parameters.
type Connector struct {
	Addr     string
	User     string
	Password string
	DB       string
	Params   url.Values
}

// compatDSNre rewrites go-sql-driver/mysql style addresses like:
//
//	mysql://user:pass@tcp(127.0.0.1:3306)/db?param=value
//
// into a standard RFC 3986 URL form that net/url can parse:
//
//	mysql://user:pass@127.0.0.1:3306/db?param=value
//
// The regexp is anchored to the start of the DSN and only targets the host
// portion, so it won't accidentally modify credentials or query parameters.
var compatDSNre = regexp.MustCompile(`^(mysql://(?:[^@/]*@)?)tcp\(([^)]+)\)`)

// ParseDSN takes a DSN string and splits it up into struct containing addr,
// user, password and db.
// It returns an error if unable to parse.
//
// Legacy form uses a `?` as the path separator: user:password@addr[?db]
// Standard form uses a `/`: user:password@addr/db?param=value
//
// Optional URL parameters are supported in the standard DSN form. The legacy
// form cannot carry URL parameters.
func ParseDSN(dsn string) (Connector, error) {
	ci := Connector{}

	standardDSN := false
	// If a "/" occurs after "@" and then no more "@" or "/" occur after that
	if strings.Contains(dsn, "@") {
		standardDSN = dsnRegex.MatchString(dsn)
	} else {
		// when the `@` char is not present in the dsn, then look for `/` as the db separator
		// to indicate a standard DSN. The legacy form uses the `?` char as the db separator.
		// If neither `/` or `?` are in the dsn, simply treat the dsn as the legacy form.
		standardDSN = strings.Contains(dsn, "/")
	}

	// Add a URL scheme if it isn't there so we can parse with url.Parse
	if !strings.HasPrefix(dsn, "mysql://") {
		dsn = "mysql://" + dsn
	}

	parsedDSN, parseErr := url.Parse(dsn)
	if parseErr != nil {
		// If parsing fails, try to rewrite `tcp(127.0.0.1:3306)` to `127.0.0.1:3306` and try again.
		// This is for compatibility with go-sql-driver/mysql.
		dsn = compatDSNre.ReplaceAllString(dsn, "$1$2")
		parsedDSN, parseErr = url.Parse(dsn)
		if parseErr != nil {
			return ci, errors.Errorf("invalid dsn, must be user:password@addr[/db[?param=X]]")
		}
	}

	ci.Addr = parsedDSN.Host
	if parsedDSN.User != nil {
		ci.User = parsedDSN.User.Username()
		// We ignore the second argument as that is just a flag for existence of a password
		// If not set we get empty string anyway
		ci.Password, _ = parsedDSN.User.Password()
	}

	if standardDSN {
		// parsedDSN.Path is either empty (no db provided) or begins with "/".
		ci.DB = strings.TrimPrefix(parsedDSN.Path, "/")
		ci.Params = parsedDSN.Query()
	} else {
		ci.DB = parsedDSN.RawQuery
		// Legacy DSNs cannot carry URL parameters; keep Params empty for safety.
		ci.Params = url.Values{}
	}

	return ci, nil
}

// Open takes a supplied DSN string and opens a connection
// See ParseDSN for more information on the form of the DSN
func (d driver) Open(dsn string) (sqldriver.Conn, error) {
	ci, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return ci.Connect(context.Background())
}

func (ci Connector) Connect(ctx context.Context) (sqldriver.Conn, error) {
	var c *client.Conn
	var err error
	// by default database/sql driver retries will be enabled
	retries := true

	var timeout time.Duration
	configuredOptions := make([]client.Option, 0, len(ci.Params))
	for key, values := range ci.Params {
		if len(values) == 0 {
			return nil, errors.Errorf("connection option %s requires a value", key)
		}

		value := values[0]
		switch key {
		case "ssl", "tls":
			switch value {
			case "true":
				// This actually does insecureSkipVerify
				// But not even sure if it makes sense to handle false? According to
				// client_test.go it doesn't - it'd result in an error
				configuredOptions = append(configuredOptions, UseSslOption)
			case "custom":
				// I was too concerned about mimicking what go-sql-driver/mysql does which will
				// allow any name for a custom tls profile and maps the query parameter value to
				// that TLSConfig variable... there is no need to be that clever.
				// Instead of doing that, let's store required custom TLSConfigs in a map that
				// uses the DSN address as the key
				customTLSMutex.Lock()
				tlsCfg := customTLSConfigMap[ci.Addr]
				customTLSMutex.Unlock()
				if tlsCfg == nil {
					// Without a config the client would connect in plaintext.
					return nil, errors.Errorf("%s=custom requires a TLS config for address %q: set it with SetCustomTLSConfig", key, ci.Addr)
				}
				configuredOptions = append(configuredOptions, func(tlsCfg *tls.Config) client.Option {
					return func(c *client.Conn) error {
						c.SetTLSConfig(tlsCfg)
						return nil
					}
				}(tlsCfg))
			case "false":
				// No options to enable
			case "skip-verify":
				// See description for "true".
				configuredOptions = append(configuredOptions, UseSslSkipVerifyOption)
			default:
				return nil, errors.Errorf("Supported options for %s are true,false,custom or skip-verify", key)
			}
		case "timeout":
			if timeout, err = time.ParseDuration(value); err != nil {
				return nil, errors.Wrap(err, "invalid duration value for timeout option")
			}
		case "retries":
			// by default keep the golang database/sql retry behavior enabled unless
			// the retries driver option is explicitly set to 'off'
			retries = !strings.EqualFold(value, "off")
		default:
			if option, ok := options[key]; ok {
				opt := func(o DriverOption, v string) client.Option {
					return func(c *client.Conn) error {
						return o(c, v)
					}
				}(option, value)
				configuredOptions = append(configuredOptions, opt)
			} else {
				return nil, errors.Errorf("unsupported connection option: %s", key)
			}
		}
	}

	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	c, err = client.ConnectWithContext(ctx, ci.Addr, ci.User, ci.Password, ci.DB, timeout, configuredOptions...)
	if err != nil {
		return nil, err
	}

	contexts := make(chan context.Context)
	st := &state{contexts: contexts, conn: c, useStdLibErrors: retries}
	go func() {
		ctx := context.Background()
		for {
			var ok bool
			select {
			case <-ctx.Done():
				ctx = context.Background()
				// Interrupt the in-flight I/O.
				st.invalidate()
			case ctx, ok = <-contexts:
				if !ok {
					return
				}
			}
		}
	}()

	// if retries are 'on' then return sqldriver.ErrBadConn which will trigger up to 3
	// retries by the database/sql package. If retries are 'off' then we'll return
	// the native go-mysql-org/go-mysql 'mysql.ErrBadConn' erorr which will prevent a retry.
	// In both cases the sqldriver.Validator interface is implemented and will return
	// false for IsValid() signaling the connection is bad and should be discarded.
	return &Conn{Conn: c, state: st}, nil
}

func (d driver) OpenConnector(name string) (sqldriver.Connector, error) {
	return ParseDSN(name)
}

func (ci Connector) Driver() sqldriver.Driver {
	return driver{}
}

type CheckNamedValueFunc func(*sqldriver.NamedValue) error

type state struct {
	contexts chan context.Context
	conn     *client.Conn
	// set once the connection must not be used again, and never cleared. The
	// goroutine that watches the context sets it too.
	invalid atomic.Bool
	// when true, the driver connection will return ErrBadConn from the golang Standard Library
	useStdLibErrors bool
}

func (s *state) watchCtx(ctx context.Context) func() {
	s.contexts <- ctx
	return func() {
		s.contexts <- context.Background()
	}
}

func (s *state) Close() {
	if s.contexts != nil {
		close(s.contexts)
		s.contexts = nil
	}
}

// invalidate closes the connection and makes database/sql discard it.
func (s *state) invalidate() {
	s.invalid.Store(true)
	// Close only the transport. packet.Conn.Close also resets the packet
	// sequence, which is owned by the goroutine running the operation.
	_ = s.conn.Conn.Conn.Close()
}

// checkBadConn invalidates the connection if err is mysql.ErrBadConn, and
// reports whether it is. The reply may still arrive after such an error, and
// the next statement would take it for its own.
func (s *state) checkBadConn(err error) bool {
	if !mysql.ErrorEqual(err, mysql.ErrBadConn) {
		return false
	}
	s.invalidate()
	return true
}

type Conn struct {
	*client.Conn
	state *state
}

func (c *Conn) watchCtx(ctx context.Context) func() {
	return c.state.watchCtx(ctx)
}

func (c *Conn) CheckNamedValue(nv *sqldriver.NamedValue) error {
	for _, nvChecker := range namedValueCheckers {
		err := nvChecker(nv)
		if err == nil {
			// we've found a CheckNamedValueFunc that handled this named value
			// no need to keep looking
			return nil
		}
		// we've found an error, if the error is driver.ErrSkip then
		// keep looking otherwise return the unknown error
		if !goErrors.Is(err, sqldriver.ErrSkip) {
			return err
		}
	}
	return sqldriver.ErrSkip
}

func (c *Conn) IsValid() bool {
	return !c.state.invalid.Load()
}

func (c *Conn) Ping(ctx context.Context) error {
	defer c.watchCtx(ctx)()
	if err := c.Conn.Ping(); err != nil {
		c.state.checkBadConn(err)
		if err == context.DeadlineExceeded || err == context.Canceled {
			return err
		}
		return sqldriver.ErrBadConn
	}
	return nil
}

func (c *Conn) Prepare(query string) (sqldriver.Stmt, error) {
	st, err := c.Conn.Prepare(query)
	if err != nil {
		c.state.checkBadConn(err)
		return nil, errors.Trace(err)
	}

	return &stmt{Stmt: st, connectionState: c.state}, nil
}

func (c *Conn) PrepareContext(ctx context.Context, query string) (sqldriver.Stmt, error) {
	defer c.watchCtx(ctx)()
	return c.Prepare(query)
}

func (c *Conn) Close() error {
	c.state.Close()
	if c.state.invalid.Load() {
		// invalidate has closed it already.
		return nil
	}
	return c.Conn.Close()
}

func (c *Conn) Begin() (sqldriver.Tx, error) {
	err := c.Conn.Begin()
	if err != nil {
		c.state.checkBadConn(err)
		return nil, errors.Trace(err)
	}

	return &tx{Conn: c.Conn, state: c.state}, nil
}

var isolationLevelTransactionIsolation = map[sql.IsolationLevel]string{
	sql.LevelDefault:         "",
	sql.LevelRepeatableRead:  "REPEATABLE READ",
	sql.LevelReadCommitted:   "READ COMMITTED",
	sql.LevelReadUncommitted: "READ UNCOMMITTED",
	sql.LevelSerializable:    "SERIALIZABLE",
}

func (c *Conn) BeginTx(ctx context.Context, opts sqldriver.TxOptions) (sqldriver.Tx, error) {
	defer c.watchCtx(ctx)()

	isolation := sql.IsolationLevel(opts.Isolation)
	txIsolation, ok := isolationLevelTransactionIsolation[isolation]
	if !ok {
		return nil, fmt.Errorf("invalid mysql transaction isolation level %s", isolation)
	}
	err := c.Conn.BeginTx(opts.ReadOnly, txIsolation)
	if err != nil {
		c.state.checkBadConn(err)
		return nil, errors.Trace(err)
	}
	return &tx{Conn: c.Conn, state: c.state}, nil
}

func buildArgs(args []sqldriver.Value) []any {
	a := make([]any, len(args))

	for i, arg := range args {
		a[i] = arg
	}

	return a
}

func buildNamedArgs(args []sqldriver.NamedValue) []any {
	a := make([]any, len(args))

	for i, arg := range args {
		a[i] = arg.Value
	}

	return a
}

func (s *state) replyError(err error) error {
	if s.checkBadConn(err) && s.useStdLibErrors {
		return sqldriver.ErrBadConn
	}
	return errors.Trace(err)
}

func (c *Conn) Exec(query string, args []sqldriver.Value) (sqldriver.Result, error) {
	a := buildArgs(args)
	r, err := c.Execute(query, a...)
	if err != nil {
		return nil, c.state.replyError(err)
	}
	return &result{r}, nil
}

func (c *Conn) ExecContext(ctx context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Result, error) {
	defer c.watchCtx(ctx)()
	a := buildNamedArgs(args)
	r, err := c.Execute(query, a...)
	if err != nil {
		return nil, c.state.replyError(err)
	}
	return &result{r}, nil
}

func (c *Conn) Query(query string, args []sqldriver.Value) (sqldriver.Rows, error) {
	a := buildArgs(args)
	r, err := c.Execute(query, a...)
	if err != nil {
		return nil, c.state.replyError(err)
	}
	return newRows(r.Resultset)
}

func (c *Conn) QueryContext(ctx context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Rows, error) {
	defer c.watchCtx(ctx)()
	a := buildNamedArgs(args)
	r, err := c.Execute(query, a...)
	if err != nil {
		return nil, c.state.replyError(err)
	}
	return newRows(r.Resultset)
}

type stmt struct {
	*client.Stmt
	connectionState *state
}

func (s *stmt) watchCtx(ctx context.Context) func() {
	return s.connectionState.watchCtx(ctx)
}

func (s *stmt) Close() error {
	if s.connectionState.invalid.Load() {
		// The server has dropped the statement together with the connection.
		return nil
	}
	err := s.Stmt.Close()
	s.connectionState.checkBadConn(err)
	return err
}

func (s *stmt) NumInput() int {
	return s.ParamNum()
}

func (s *stmt) Exec(args []sqldriver.Value) (sqldriver.Result, error) {
	a := buildArgs(args)
	r, err := s.Execute(a...)
	if err != nil {
		return nil, s.connectionState.replyError(err)
	}
	return &result{r}, nil
}

func (s *stmt) ExecContext(ctx context.Context, args []sqldriver.NamedValue) (sqldriver.Result, error) {
	defer s.watchCtx(ctx)()

	a := buildNamedArgs(args)
	r, err := s.Execute(a...)
	if err != nil {
		return nil, s.connectionState.replyError(err)
	}
	return &result{r}, nil
}

func (s *stmt) Query(args []sqldriver.Value) (sqldriver.Rows, error) {
	a := buildArgs(args)
	r, err := s.Execute(a...)
	if err != nil {
		return nil, s.connectionState.replyError(err)
	}
	return newRows(r.Resultset)
}

func (s *stmt) QueryContext(ctx context.Context, args []sqldriver.NamedValue) (sqldriver.Rows, error) {
	defer s.watchCtx(ctx)()

	a := buildNamedArgs(args)
	r, err := s.Execute(a...)
	if err != nil {
		return nil, s.connectionState.replyError(err)
	}
	return newRows(r.Resultset)
}

type tx struct {
	*client.Conn
	state *state
}

func (t *tx) Commit() error {
	err := t.Conn.Commit()
	t.state.checkBadConn(err)
	return err
}

func (t *tx) Rollback() error {
	err := t.Conn.Rollback()
	t.state.checkBadConn(err)
	return err
}

type result struct {
	*mysql.Result
}

func (r *result) LastInsertId() (int64, error) {
	return int64(r.InsertId), nil
}

func (r *result) RowsAffected() (int64, error) {
	return int64(r.AffectedRows), nil
}

type rows struct {
	*mysql.Resultset

	columns []string
	step    int
}

func newRows(r *mysql.Resultset) (*rows, error) {
	if r == nil {
		return nil, fmt.Errorf("invalid mysql query, no correct result")
	}

	rs := new(rows)
	rs.Resultset = r

	rs.columns = make([]string, len(r.Fields))

	for i, f := range r.Fields {
		rs.columns[i] = utils.ByteSliceToString(f.Name)
	}
	rs.step = 0

	return rs, nil
}

func (r *rows) Columns() []string {
	return r.columns
}

// ColumnTypeLength reports characters for VARCHAR and bytes for VARBINARY.
func (r *rows) ColumnTypeLength(index int) (int64, bool) {
	field := r.Fields[index]
	if field.Type != mysql.MYSQL_TYPE_VAR_STRING && field.Type != mysql.MYSQL_TYPE_VARCHAR {
		return 0, false
	}

	// The server sends the maximum byte length in the result character set.
	collation, err := charset.GetCollationByID(int(field.Charset))
	if err != nil {
		return 0, false
	}
	cs, err := charset.GetCharsetInfo(collation.CharsetName)
	if err != nil {
		return 0, false
	}
	length, width := int64(field.ColumnLength), int64(cs.Maxlen)
	if width <= 0 || length%width != 0 {
		return 0, false
	}
	return length / width, true
}

func (r *rows) Close() error {
	r.step = -1
	return nil
}

func (r *rows) Next(dest []sqldriver.Value) error {
	if r.step >= r.RowNumber() {
		return io.EOF
	} else if r.step == -1 {
		return io.ErrUnexpectedEOF
	}

	for i := 0; i < r.ColumnNumber(); i++ {
		value, err := r.GetValue(r.step, i)
		if err != nil {
			return err
		}

		dest[i] = sqldriver.Value(value)
	}

	r.step++

	return nil
}

var driverName = "mysql"

func init() {
	sql.Register(driverName, driver{})
}

// SetCustomTLSConfig sets a custom TLSConfig for the address (host:port) of the supplied DSN,
// for connections to that address with ssl=custom. Without it they are refused.
// It requires a full import of the driver (not by side-effects only).
// Example of supplying a custom CA, no client cert, no key, validating the
// certificate, and supplying a serverName for the validation:
//
// driver.SetCustomTLSConfig(CaPem, make([]byte, 0), make([]byte, 0), false, "my.domain.name")
func SetCustomTLSConfig(dsn string, caPem []byte, certPem []byte, keyPem []byte, insecureSkipVerify bool, serverName string) error {
	// Extract addr from dsn, as Connect does: the address is the key.
	var addr string
	if parsed, err := url.Parse(dsn); err == nil {
		addr = parsed.Host
	}
	if addr == "" {
		// A DSN without a scheme, or with tcp(host:port).
		ci, err := ParseDSN(dsn)
		if err != nil || ci.Addr == "" {
			return errors.Errorf("Unable to parse DSN. Need to extract address to use as key for storing custom TLS config")
		}
		addr = ci.Addr
	}

	// I thought about using serverName instead of addr below, but decided against that as
	// having multiple CA certs for one hostname is likely when you have services running on
	// different ports.

	customTLSMutex.Lock()
	// Basic pass-through function so we can just import the driver
	customTLSConfigMap[addr] = client.NewClientTLSConfig(caPem, certPem, keyPem, insecureSkipVerify, serverName)
	customTLSMutex.Unlock()

	return nil
}

// SetDSNOptions sets custom options to the driver that allows modifications to the connection.
// It requires a full import of the driver (not by side-effects only).
// Example of supplying a custom option:
//
//	driver.SetDSNOptions(map[string]DriverOption{
//			"my_option": func(c *client.Conn, value string) error {
//				c.SetCapability(mysql.CLIENT_CAN_HANDLE_EXPIRED_PASSWORDS)
//				return nil
//			},
//		})
func SetDSNOptions(customOptions map[string]DriverOption) {
	maps.Copy(options, customOptions)
}

// AddNamedValueChecker sets a custom NamedValueChecker for the driver connection which
// allows for more control in handling Go and database types beyond the default Value types.
// See https://pkg.go.dev/database/sql/driver#NamedValueChecker
// Usage requires a full import of the driver (not by side-effects only). Also note that
// this function is not concurrent-safe, and should only be executed while setting up the driver
// before establishing any connections via `sql.Open()`.
func AddNamedValueChecker(nvCheckFunc ...CheckNamedValueFunc) {
	namedValueCheckers = append(namedValueCheckers, nvCheckFunc...)
}
