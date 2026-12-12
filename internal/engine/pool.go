//go:build duckdb_arrow

package engine

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/duckdb/duckdb-go/v2"
	"go.opentelemetry.io/otel/trace"
)

// ArrowConn wraps a raw DuckDB connection and its Arrow interface.
type ArrowConn struct {
	conn  driver.Conn
	Arrow *duckdb.Arrow

	// dirty records that a statement which mutates connection-local state
	// (SET, PRAGMA, ATTACH, CREATE TEMP …) ran on this connection, so the
	// pool must not hand it to another client. See [ArrowConn.MarkDirty].
	dirty atomic.Bool

	// abortedRollbacks counts server-initiated rollbacks of invalidated
	// transactions. See [ArrowConn.RollbackAborted].
	abortedRollbacks atomic.Uint64
}

// MarkDirty flags the connection as carrying client-visible connection-local
// state. A dirty connection is destroyed and replaced instead of being reused
// when it is returned to the pool.
func (ac *ArrowConn) MarkDirty() { ac.dirty.Store(true) }

// IsDirty reports whether [ArrowConn.MarkDirty] was called on this connection.
func (ac *ArrowConn) IsDirty() bool { return ac.dirty.Load() }

// ExecContext executes a SQL statement that does not return rows.
func (ac *ArrowConn) ExecContext(ctx context.Context, query string, args ...any) (int64, error) {
	execer, ok := ac.conn.(driver.ExecerContext)
	if !ok {
		return 0, errNoExecer
	}
	var named []driver.NamedValue
	for i, a := range args {
		named = append(named, driver.NamedValue{Ordinal: i + 1, Value: a})
	}
	result, err := execer.ExecContext(ctx, query, named)
	if err != nil {
		return 0, err
	}
	n, _ := result.RowsAffected()
	return n, nil
}

// BeginTx starts a transaction on the connection.
func (ac *ArrowConn) BeginTx(ctx context.Context) (driver.Tx, error) {
	beginner, ok := ac.conn.(driver.ConnBeginTx)
	if !ok {
		return nil, errNoBeginner
	}
	return beginner.BeginTx(ctx, driver.TxOptions{})
}

// TxnIntent classifies a transaction-control statement's direction. Returned by
// [ArrowConn.ClassifyTxnStatement] alongside the parser-level confirmation that
// the statement is in fact transaction-control.
type TxnIntent int

const (
	TxnIntentNone     TxnIntent = iota // not a transaction-control statement
	TxnIntentBegin                     // BEGIN / START TRANSACTION
	TxnIntentCommit                    // COMMIT / END
	TxnIntentRollback                  // ROLLBACK / ABORT
)

// txnIntentOf reads the direction of a statement DuckDB has already typed as
// transaction-control. Anything unrecognized counts as a commit, the reading
// that fails loudly on an aborted transaction instead of reporting success.
func txnIntentOf(query string) TxnIntent {
	switch leadingKeyword(query) {
	case "BEGIN", "START":
		return TxnIntentBegin
	case "ROLLBACK", "ABORT":
		return TxnIntentRollback
	default:
		return TxnIntentCommit
	}
}

// leadingKeyword returns query's first SQL keyword in upper case, past anything
// DuckDB's parser ignores in front of it: whitespace, including the Unicode
// spaces and zero-width characters it accepts, comments, which nest, and empty
// statements.
func leadingKeyword(query string) string {
	s := query
	for {
		s = strings.TrimLeftFunc(s, func(r rune) bool {
			return unicode.IsSpace(r) || unicode.Is(unicode.Cf, r) || r == ';'
		})
		switch {
		case strings.HasPrefix(s, "--"):
			end := strings.IndexAny(s, "\r\n")
			if end < 0 {
				return ""
			}
			s = s[end+1:]
		case strings.HasPrefix(s, "/*"):
			s = skipBlockComment(s)
		default:
			end := strings.IndexFunc(s, func(r rune) bool {
				return r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r)
			})
			if end < 0 {
				end = len(s)
			}
			return strings.ToUpper(s[:end])
		}
	}
}

// skipBlockComment returns s past the block comment it starts with, or nothing
// if the comment doesn't end, which DuckDB rejects as a syntax error anyway.
func skipBlockComment(s string) string {
	depth := 0
	for i := 0; i+1 < len(s); i++ {
		switch s[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			i++
			if depth == 0 {
				return s[i+1:]
			}
		}
	}
	return ""
}

// statementType asks DuckDB to classify query without running any of it.
// Returns STATEMENT_TYPE_INVALID when the statement cannot be prepared (syntax
// error, unknown table, …); callers treat that as "no classification
// available". Returns STATEMENT_TYPE_MULTI when query expands to more than one
// statement.
//
// It must use the driver's plain Prepare. PrepareContext is not its cancellable
// twin: for multi-statement SQL it executes every statement but the last and
// prepares the last, so classifying `INSERT …; SELECT 1` performed the INSERT,
// and the real execution then performed it again. Prepare refuses such SQL
// without running anything, and the two differ in no other way that matters
// here: neither can interrupt a prepare in flight, only check ctx up front.
//
// That refusal is an untyped error, while everything DuckDB itself rejects is a
// *duckdb.Error, which is how the two are told apart. The other untyped errors
// (empty query, closed connection) also land on MULTI: it only costs a recycled
// connection, which is the safe answer for SQL that can't be classified.
func (ac *ArrowConn) statementType(ctx context.Context, query string) duckdb.StmtType {
	if ctx.Err() != nil {
		return duckdb.STATEMENT_TYPE_INVALID
	}
	stmt, err := ac.conn.Prepare(query)
	if err != nil {
		var duckErr *duckdb.Error
		if errors.As(err, &duckErr) {
			return duckdb.STATEMENT_TYPE_INVALID
		}
		return duckdb.STATEMENT_TYPE_MULTI
	}
	defer func() { _ = stmt.Close() }()

	duckStmt, ok := stmt.(*duckdb.Stmt)
	if !ok {
		return duckdb.STATEMENT_TYPE_INVALID
	}
	t, err := duckStmt.StatementType()
	if err != nil {
		return duckdb.STATEMENT_TYPE_INVALID
	}
	return t
}

// mutatesConnState reports whether a statement of type t leaves state behind
// on the connection that a subsequent borrower of the same connection would
// observe — settings (SET/PRAGMA), attached databases, temporary objects, or
// an open transaction. Such connections are recycled rather than pooled.
//
// CREATE/DROP/ALTER are included because DuckDB's statement type does not
// distinguish `CREATE TEMP TABLE` from `CREATE TABLE`; recycling on schema DDL
// is cheap relative to how rarely analytics clients issue it.
//
// STATEMENT_TYPE_MULTI falls to the default: a script can do any of this, and
// nothing looks inside it.
func mutatesConnState(t duckdb.StmtType) bool {
	switch t {
	case duckdb.STATEMENT_TYPE_SELECT,
		duckdb.STATEMENT_TYPE_INSERT,
		duckdb.STATEMENT_TYPE_UPDATE,
		duckdb.STATEMENT_TYPE_DELETE,
		duckdb.STATEMENT_TYPE_EXPLAIN,
		duckdb.STATEMENT_TYPE_ANALYZE,
		duckdb.STATEMENT_TYPE_RELATION,
		duckdb.STATEMENT_TYPE_LOGICAL_PLAN:
		return false
	case duckdb.STATEMENT_TYPE_INVALID:
		// Unparseable: it cannot have run, so it cannot have dirtied anything.
		return false
	default:
		return true
	}
}

// ClassifyStatement parses query with DuckDB and, as a side effect, marks the
// connection dirty when the statement would leave connection-local state
// behind. It returns the transaction intent so callers can decide whether a
// redundant BEGIN/COMMIT should be skipped, and DuckDB's own statement type
// so callers can enforce statement-level policy (the server uses it to reject
// client-issued INSTALL/LOAD — both surface as STATEMENT_TYPE_LOAD).
//
// The direction uses the first SQL keyword, which is safe because DuckDB's
// parser has already validated the statement is in the TRANSACTION category.
func (ac *ArrowConn) ClassifyStatement(ctx context.Context, query string) (TxnIntent, duckdb.StmtType) {
	t := ac.statementType(ctx, query)
	if mutatesConnState(t) {
		ac.MarkDirty()
	}
	if t != duckdb.STATEMENT_TYPE_TRANSACTION {
		return TxnIntentNone, t
	}
	return txnIntentOf(query), t
}

// ClassifyTxnStatement reports the transaction intent of query without
// touching the connection's dirty flag. Prefer [ArrowConn.ClassifyStatement]
// on paths that go on to execute the statement.
func (ac *ArrowConn) ClassifyTxnStatement(ctx context.Context, query string) TxnIntent {
	if ac.statementType(ctx, query) != duckdb.STATEMENT_TYPE_TRANSACTION {
		return TxnIntentNone
	}
	return txnIntentOf(query)
}

// IsTransactionStatement reports whether query is a transaction-control
// statement (BEGIN, COMMIT, ROLLBACK, …) as classified by DuckDB's own
// parser. Thin shorthand over [ArrowConn.ClassifyTxnStatement].
func (ac *ArrowConn) IsTransactionStatement(ctx context.Context, query string) bool {
	return ac.ClassifyTxnStatement(ctx, query) != TxnIntentNone
}

// TxnState is what the connection's current transaction, if any, will accept.
type TxnState int

const (
	TxnStateNone    TxnState = iota // autocommit: no explicit transaction open
	TxnStateActive                  // inside an explicit transaction
	TxnStateAborted                 // inside one an earlier error invalidated
)

// TransactionState reports the connection's explicit-transaction state.
//
// Detection trick: “current_transaction_id()“ is stable across all
// statements within a single explicit transaction, but increments for every
// statement in autocommit mode (because each statement is its own implicit
// transaction). Two consecutive probes that return the same id mean we're
// inside an explicit transaction; differing ids mean autocommit.
//
// An invalidated transaction refuses the probe itself with a transaction
// error, which is the answer rather than a failure: the client's way out is a
// ROLLBACK, and it has to reach DuckDB. As of DuckDB 2.0.1 every error
// invalidates: a syntax error such as `SELEC 1`, a misspelled table or column,
// a failed cast. 2.0.0 spared syntax errors; 1.5 spared catalog and binder
// errors too. TestInvalidationPolicy pins these down.
//
// Used by the server to avoid issuing a BEGIN that would collide with a
// transaction another client layer already opened (such collisions abort
// DuckDB's txn even when the BEGIN error is otherwise swallowed). Avoids
// substring matching of error messages or stateful tracking that could drift
// from DuckDB's view of the world.
func (ac *ArrowConn) TransactionState(ctx context.Context) (TxnState, error) {
	const q = "SELECT current_transaction_id()"
	id1, err := scanTxnID(ctx, ac, q)
	if err != nil {
		return txnStateFromProbeError(err)
	}
	id2, err := scanTxnID(ctx, ac, q)
	if err != nil {
		return txnStateFromProbeError(err)
	}
	if id1 == id2 {
		return TxnStateActive, nil
	}
	return TxnStateNone, nil
}

func txnStateFromProbeError(err error) (TxnState, error) {
	var duckErr *duckdb.Error
	if errors.As(err, &duckErr) && duckErr.Type == duckdb.ErrorTypeTransaction {
		return TxnStateAborted, nil
	}
	return TxnStateNone, err
}

// RollbackAborted rolls back an invalidated transaction on the server's own
// initiative and records it, so Flight handles opened before this point can tell
// that their transaction is gone. See [ArrowConn.AbortedRollbacks].
func (ac *ArrowConn) RollbackAborted(ctx context.Context) error {
	if _, err := ac.ExecContext(ctx, "ROLLBACK"); err != nil {
		return err
	}
	ac.abortedRollbacks.Add(1)
	return nil
}

// AbortedRollbacks counts the calls to [ArrowConn.RollbackAborted] that
// succeeded on this connection.
func (ac *ArrowConn) AbortedRollbacks() uint64 { return ac.abortedRollbacks.Load() }

// SchemaProbe is the statement that learns query's result schema without
// running it: query wrapped in a subselect with LIMIT 0. Appending " LIMIT 0"
// instead would land inside a trailing line comment, and `UPDATE … RETURNING x
// LIMIT 0` is a valid statement that performs the update.
func SchemaProbe(query string) string {
	return fmt.Sprintf("SELECT * FROM (%s) AS t LIMIT 0", query)
}

// HasProbeableSchema reports whether [SchemaProbe] of query can describe its
// result, so that running the probe cannot fail on anything but the query's
// own error.
//
// Asking first matters inside a client's transaction, where a failed probe is
// not free: since DuckDB 2.0.1 every error, a syntax error included, invalidates
// the transaction (duckdb/duckdb#27292; 2.0.0 still spared syntax errors). Two
// filters, neither of which can fail:
//
//   - The statement type. Only SELECT and STATEMENT_TYPE_MULTI can be wrapped.
//     The rest must be ruled out by type, not by parsing the wrapper: DuckDB
//     2.0's parser reads “(ROLLBACK)“, “(BEGIN)“ and “(VACUUM)“ as table names,
//     so the probe would fail in the catalog, or describe a table that happens
//     to have that name. MULTI covers dynamic PIVOT, which expands to more than
//     one statement and wraps fine, and real multi-statement SQL, which doesn't.
//     STATEMENT_TYPE_INVALID answers true: the statement cannot be prepared, so
//     the probe fails with the error the client needs, and the transaction, if
//     any, was already invalidated by classifying it.
//   - The wrapper's syntax, checked with json_serialize_sql, which reports a
//     parser error as a value instead of raising it. That rules out what the
//     type lets through but cannot be wrapped: PRAGMA, typed SELECT because it is
//     rewritten into one, a trailing semicolon, a trailing line comment, and
//     real multi-statement SQL. Its other refusal, "Only SELECT statements can
//     be serialized", is dynamic PIVOT, which parses.
func (ac *ArrowConn) HasProbeableSchema(ctx context.Context, query string) bool {
	switch ac.statementType(ctx, query) {
	case duckdb.STATEMENT_TYPE_INVALID:
		return true
	case duckdb.STATEMENT_TYPE_SELECT, duckdb.STATEMENT_TYPE_MULTI:
		// The check itself fails only where the probe can't cost anything
		// more: on a transaction already invalidated, or a canceled ctx. The
		// probe then reports what the client needs to know.
		ok, err := ac.parses(ctx, SchemaProbe(query))
		return err != nil || ok
	default:
		return false
	}
}

// parses reports whether DuckDB's parser accepts query, without raising a
// parser error on this connection.
func (ac *ArrowConn) parses(ctx context.Context, query string) (bool, error) {
	queryer, ok := ac.conn.(driver.QueryerContext)
	if !ok {
		return false, errNoQueryer
	}
	rows, err := queryer.QueryContext(ctx, "SELECT json_serialize_sql(?::VARCHAR)::VARCHAR",
		[]driver.NamedValue{{Ordinal: 1, Value: query}})
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	dest := []driver.Value{nil}
	if err := rows.Next(dest); err != nil {
		return false, err
	}
	raw, ok := dest[0].(string)
	if !ok {
		return false, errUnexpectedSerializeType
	}
	var res struct {
		Error     bool   `json:"error"`
		ErrorType string `json:"error_type"`
	}
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		return false, fmt.Errorf("decode json_serialize_sql: %w", err)
	}
	return !res.Error || res.ErrorType != "parser", nil
}

func scanTxnID(ctx context.Context, ac *ArrowConn, q string) (int64, error) {
	queryer, ok := ac.conn.(driver.QueryerContext)
	if !ok {
		return 0, errNoQueryer
	}
	rows, err := queryer.QueryContext(ctx, q, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	dest := []driver.Value{nil}
	if err := rows.Next(dest); err != nil {
		return 0, err
	}
	switch v := dest[0].(type) {
	case int64:
		return v, nil
	case int32:
		return int64(v), nil
	case uint64:
		return int64(v), nil
	default:
		return 0, errUnexpectedTxnIDType
	}
}

var (
	errNoQueryer               = errors.New("connection does not implement driver.QueryerContext")
	errUnexpectedSerializeType = errors.New("json_serialize_sql did not return text")
	errNoExecer                = errors.New("connection does not implement driver.ExecerContext")
	errNoBeginner              = errors.New("connection does not implement driver.ConnBeginTx")
	// ErrConnectionsMissing is returned by Acquire when no connection became
	// free in time and some cannot be opened. The cause is in the server's
	// log, not in the error: it can name internal endpoints.
	ErrConnectionsMissing  = errors.New("the server cannot open new database connections; it keeps retrying")
	errUnexpectedTxnIDType = errors.New("unexpected current_transaction_id() type")
	// ErrPoolClosed is returned by Acquire once the pool has been closed.
	ErrPoolClosed = errors.New("connection pool is closed")
)

// ArrowPool is a bounded pool of Arrow-enabled DuckDB connections.
//
// Connections are sanitized on release: any transaction the client left open
// is rolled back, and a connection that accumulated connection-local state is
// destroyed and replaced with a freshly booted one. Without that, a client
// that disconnects mid-transaction would hand the next borrower a connection
// sitting inside its transaction — the next BEGIN gets skipped as redundant
// and the two clients silently share one transaction.
type ArrowPool struct {
	pool chan *ArrowConn
	// newConn boots a replacement connection (running the connector's boot
	// SQL, so replacements start from the same state as the originals).
	newConn func() (*ArrowConn, error)
	metrics *poolMetrics
	// label tells this pool's metrics apart from another's in the same
	// process ("" for the main pool, which keeps its unlabeled series).
	label string

	mu     sync.Mutex
	closed bool
	// missing counts slots whose connection could not be replaced yet. Each
	// has a goroutine retrying it.
	missing int
	// done is closed with the pool and stops those goroutines.
	done chan struct{}

	// Retry delay (doubling from min to max) and how long Acquire waits while
	// slots are missing. Fields so that tests can shorten them.
	retryMin, retryMax, missingWait time.Duration
	// live tracks every connection the pool owns, including ones currently
	// checked out, so Close can shut all of them down.
	live map[*ArrowConn]struct{}
}

// NewArrowPool creates a pool of size Arrow connections from the given connector.
func NewArrowPool(connector *duckdb.Connector, size int) (*ArrowPool, error) {
	return NewLabeledArrowPool(connector, size, "")
}

// NewLabeledArrowPool is [NewArrowPool] for a second pool in the same process:
// its metrics carry pool=<label>, so they don't collide with the main pool's.
func NewLabeledArrowPool(connector *duckdb.Connector, size int, label string) (*ArrowPool, error) {
	if size < 1 {
		return nil, fmt.Errorf("pool size must be at least 1, got %d", size)
	}
	p := &ArrowPool{
		pool:  make(chan *ArrowConn, size),
		live:  make(map[*ArrowConn]struct{}, size),
		label: label,
		done:  make(chan struct{}),

		retryMin:    time.Second,
		retryMax:    30 * time.Second,
		missingWait: 30 * time.Second,
	}
	// Before the boot loop below: a failure there calls Close, which stops the
	// metrics registration.
	p.metrics = newPoolMetrics(p)
	p.newConn = func() (*ArrowConn, error) {
		conn, err := connector.Connect(context.Background())
		if err != nil {
			return nil, err
		}
		ar, err := duckdb.NewArrowFromConn(conn)
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		return &ArrowConn{conn: conn, Arrow: ar}, nil
	}

	for range size {
		ac, err := p.newConn()
		if err != nil {
			p.Close()
			return nil, err
		}
		p.put(ac)
	}
	return p, nil
}

// Acquire blocks until an ArrowConn is available or ctx is canceled. Waiting
// for other queries has no limit of its own; waiting for connections that
// cannot be opened ends in [ErrConnectionsMissing].
func (p *ArrowPool) Acquire(ctx context.Context) (*ArrowConn, error) {
	start := time.Now()
	// The wait is measured on every path, failed ones included: an acquire that
	// ends in a deadline is precisely the saturation signal worth keeping.
	defer func() {
		p.metrics.acquireDuration.Record(ctx, time.Since(start).Seconds(), MetricLabel(p.label))
	}()

	select {
	case ac, ok := <-p.pool:
		if !ok {
			return nil, ErrPoolClosed
		}
		return ac, nil
	default:
	}

	// Nothing idle. An event rather than a span: the wait is one moment in the
	// caller's span, and it says why that span is about to look slow.
	trace.SpanFromContext(ctx).AddEvent("pool.exhausted")

	limit := time.NewTicker(p.missingWait)
	defer limit.Stop()
	for {
		select {
		case ac, ok := <-p.pool:
			if !ok {
				return nil, ErrPoolClosed
			}
			return ac, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-limit.C:
			if n := p.Missing(); n > 0 {
				return nil, fmt.Errorf("%w (%d of %d missing)", ErrConnectionsMissing, n, p.Cap())
			}
		}
	}
}

// TryAcquire returns an idle connection without blocking, or (nil, false) if
// the pool is empty or closed.
func (p *ArrowPool) TryAcquire() (*ArrowConn, bool) {
	select {
	case ac, ok := <-p.pool:
		if !ok {
			return nil, false
		}
		return ac, true
	default:
		return nil, false
	}
}

// Release returns an ArrowConn to the pool, recycling it first if it carries
// client-visible state. Callers must not touch ac after calling Release.
//
// A connection is only pooled again when it is provably clean: every statement
// the server runs on a client's behalf is classified first (see
// [ArrowConn.ClassifyStatement]), and anything that can leave state behind —
// BEGIN, SET, PRAGMA, ATTACH, DDL — marks the connection dirty. A dirty
// connection is destroyed rather than reused. Without that, a client that
// disconnects mid-transaction hands the next borrower a connection sitting
// inside its transaction: the next BEGIN gets skipped as redundant and the two
// clients silently share one transaction, with the second one's COMMIT
// committing the first one's writes.
func (p *ArrowPool) Release(ac *ArrowConn) {
	if ac == nil {
		return
	}
	if ac.IsDirty() {
		p.discard(ac, recycleDirty)
		return
	}
	p.put(ac)
}

// Discard destroys ac and replaces it with a freshly booted connection. Use it
// for connections whose client vanished while connection-local state (temp
// tables, SET, ATTACH, an open transaction) may still be present.
//
// Closing is what makes this airtight: DuckDB rolls back the connection's
// active transaction and drops its temporary objects and setting overrides
// when the connection goes away, and the replacement re-runs the connector's
// boot SQL, so it starts from exactly the same state as the originals.
// Callers must not touch ac afterwards.
//
// If the replacement cannot be opened, the slot is retried in the background
// until it can be: a pool that only ever shrinks ends with every query waiting
// forever on a server that looks healthy.
func (p *ArrowPool) Discard(ac *ArrowConn) {
	p.discard(ac, recycleDiscarded)
}

func (p *ArrowPool) discard(ac *ArrowConn, reason string) {
	if ac == nil {
		return
	}
	p.metrics.recordRecycled(reason, p.label)
	p.mu.Lock()
	closed := p.closed
	delete(p.live, ac)
	p.mu.Unlock()
	_ = ac.conn.Close()
	if closed {
		return
	}

	if p.replace() {
		return
	}
	p.mu.Lock()
	p.missing++
	p.mu.Unlock()
	go p.retryReplace()
}

// replace opens a connection and pools it. Reports whether it succeeded.
func (p *ArrowPool) replace() bool {
	ac, err := p.newConn()
	if err != nil {
		p.metrics.replaceFailed.Add(context.Background(), 1, MetricLabel(p.label))
		slog.Error("failed to replace pooled connection; retrying",
			slog.String("pool", p.label), slog.String("error", err.Error()))
		return false
	}
	p.put(ac)
	return true
}

func (p *ArrowPool) retryReplace() {
	for delay := p.retryMin; ; delay = min(2*delay, p.retryMax) {
		select {
		case <-p.done:
			return
		case <-time.After(delay):
		}
		if p.replace() {
			break
		}
	}
	p.mu.Lock()
	p.missing--
	p.mu.Unlock()
	slog.Info("replaced pooled connection after retrying", slog.String("pool", p.label))
}

// Missing returns how many of the pool's connections could not be replaced
// yet.
func (p *ArrowPool) Missing() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.missing
}

// put returns ac to the idle channel, or closes it if the pool is shutting
// down. The lock makes the closed-check and the send atomic with respect to
// Close, so a late Release can never push into a drained or closed pool.
func (p *ArrowPool) put(ac *ArrowConn) {
	p.mu.Lock()
	if !p.closed {
		// Non-blocking: the pool can only be full if a connection was
		// released twice, and blocking here while holding the lock would
		// wedge the whole pool. Drop the surplus connection instead.
		select {
		case p.pool <- ac:
			p.live[ac] = struct{}{}
			p.mu.Unlock()
			return
		default:
			slog.Error("pool overflow on release; closing surplus connection")
		}
	}
	delete(p.live, ac)
	p.mu.Unlock()
	_ = ac.conn.Close()
}

// Label is the pool's metric label ("" for the main pool).
func (p *ArrowPool) Label() string { return p.label }

// Len returns the number of currently available connections in the pool.
func (p *ArrowPool) Len() int { return len(p.pool) }

// Cap returns the total capacity of the pool.
func (p *ArrowPool) Cap() int { return cap(p.pool) }

// Close closes every connection the pool owns, including ones still checked
// out. Releasing a connection after Close closes it instead of pooling it.
func (p *ArrowPool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.done)
	p.metrics.stop()
	conns := make([]*ArrowConn, 0, len(p.live))
	for ac := range p.live {
		conns = append(conns, ac)
	}
	p.live = make(map[*ArrowConn]struct{})
	// Closing the channel makes a blocked or subsequent Acquire fail with
	// ErrPoolClosed instead of hanging forever. Sends are guarded by closed
	// under this same lock, so no send can race with the close.
	close(p.pool)
	p.mu.Unlock()

	// Drain whatever was idle, then close everything the pool owned —
	// including connections still checked out by in-flight calls.
	for range p.pool { //nolint:revive // draining
	}
	for _, ac := range conns {
		_ = ac.conn.Close()
	}
}
