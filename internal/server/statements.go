//go:build duckdb_arrow

package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/fairtier/duckflight/internal/auth"
	"github.com/fairtier/duckflight/internal/engine"
	"github.com/fairtier/duckflight/internal/otelutil"
	"github.com/fairtier/duckflight/internal/sqlguard"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// duckDBToGRPCCode maps DuckDB error types to appropriate gRPC status codes.
func duckDBToGRPCCode(err error) codes.Code {
	var duckErr *duckdb.Error
	if errors.As(err, &duckErr) && duckErr.Type == duckdb.ErrorTypeCatalog {
		return codes.NotFound
	}
	return codes.InvalidArgument
}

// queryError is the status for a failed query. Running out of memory gets its
// own text: DuckDB's suggests raising the limits that keep one query from
// taking the server down, and a client cannot act on it anyway.
func queryError(prefix string, err error) error {
	var duckErr *duckdb.Error
	if errors.As(err, &duckErr) && duckErr.Type == duckdb.ErrorTypeOutOfMemory {
		slog.Warn("query exceeded the server's memory or spill limit", slog.String("error", err.Error()))
		return status.Error(codes.ResourceExhausted,
			"this query needs more memory or temporary disk space than the server has free. "+
				"Select fewer columns, filter the data earlier, or split the query into steps. "+
				"If other large queries are running, try again when they have finished.")
	}
	return status.Errorf(duckDBToGRPCCode(err), "%s: %s", prefix, err)
}

// shouldSkipTxnControl reports whether a transaction-control statement
// (BEGIN/COMMIT/ROLLBACK/…) is redundant given the connection's current
// transaction state, so that it can be no-oped instead of executed. The
// collision happens in practice when two client layers manage transactions
// on the same session-pinned connection: ADBC's autocommit toggle issues
// Flight ActionBeginTransaction, while SQLAlchemy's autobegin invokes the
// dialect's do_begin/do_rollback as raw SQL. Both layers intend the same
// state transition; whichever fires first wins, and the second would
// otherwise hit DuckDB's strict state machine — which not only rejects
// the redundant call but, for BEGIN-in-BEGIN, leaves the existing
// transaction in an aborted state that breaks every subsequent statement.
//
// As a side effect the classification marks the connection dirty when the
// statement would leave connection-local state behind, so the pool recycles
// it instead of handing that state to the next borrower.
//
// A multi-statement script classifies as TxnIntentNone whatever it contains, so
// it is never skipped: its own BEGIN/COMMIT run as written, on the connection
// it landed on, and DuckDB decides. `BEGIN; …; COMMIT` works in autocommit.
// Inside an open transaction it fails loudly, and like any BEGIN-in-BEGIN it
// leaves that transaction aborted.
//
// Returns true when the statement should be skipped; otherwise the caller
// should execute it normally. All classification uses DuckDB's own parser
// ([engine.ArrowConn.ClassifyStatement]) and an explicit transaction-state
// probe ([engine.ArrowConn.TransactionState]); no error-message matching is
// involved.
//
// On an invalidated transaction only ROLLBACK runs. A COMMIT is answered by
// [rollbackAbortedCommit], and anything else that would otherwise pass unseen
// (BEGIN, or a script, which may hide a COMMIT) is refused.
//
// txnID is the Flight transaction the statement runs in, if any. A lone BEGIN
// outside both a transaction and a session is refused: its connection is gone
// when the call returns, so the statements after it would commit one by one and
// the client's ROLLBACK would undo nothing. (Without authentication there are
// no sessions at all, and BEGIN stays the no-op it always was.)
//
// An error here must not be swallowed: executing a BEGIN we failed to check
// recreates exactly the BEGIN-in-BEGIN abort this exists to prevent.
//
// The same pass applies the client statement policy — see
// [DuckFlightSQLServer.checkClientStatement].
func (s *DuckFlightSQLServer) shouldSkipTxnControl(ctx context.Context, ac *engine.ArrowConn, query, txnID string) (bool, error) {
	intent, stmtType := ac.ClassifyStatement(ctx, query)
	if err := s.checkClientStatement(query, stmtType); err != nil {
		return false, err
	}
	if intent == engine.TxnIntentNone && stmtType != duckdb.STATEMENT_TYPE_MULTI {
		return false, nil
	}
	if intent == engine.TxnIntentBegin && txnID == "" {
		if id, ok := auth.IdentityFromContext(ctx); ok && id.SessionID == "" {
			return false, errBeginWithoutSession
		}
	}
	state, err := ac.TransactionState(ctx)
	if err != nil {
		return false, status.Errorf(codes.Internal, "failed to probe transaction state: %s", err)
	}
	if state == engine.TxnStateAborted {
		switch intent {
		case engine.TxnIntentRollback:
			return false, nil
		case engine.TxnIntentCommit:
			return false, rollbackAbortedCommit(ctx, ac)
		default:
			return false, errTxnAborted
		}
	}
	switch intent {
	case engine.TxnIntentBegin:
		return state == engine.TxnStateActive, nil // BEGIN inside a txn → skip
	case engine.TxnIntentCommit, engine.TxnIntentRollback:
		return state == engine.TxnStateNone, nil // COMMIT/ROLLBACK outside a txn → skip
	}
	return false, nil
}

// errBeginWithoutSession tells the client's author what to do.
var errBeginWithoutSession = status.Error(codes.FailedPrecondition,
	"BEGIN needs a session, and this request has none: keep the server's session cookie "+
		"(ADBC: adbc.flight.sql.rpc.with_cookie_middleware=true), or use Flight SQL transactions")

// errClientExtensions is the refusal for a client-issued INSTALL/LOAD.
var errClientExtensions = status.Error(codes.PermissionDenied,
	"INSTALL/LOAD statements are managed by the server and cannot be issued by clients")

// errClientSecrets is the refusal for client secret DDL on a locked-down
// instance.
var errClientSecrets = status.Error(codes.PermissionDenied,
	"CREATE SECRET and DROP SECRET are managed by the server and cannot be issued by clients "+
		"(a statement other than SELECT/INSERT/UPDATE/DELETE that contains the word SECRET is refused)")

// secretKeyword finds the SECRET keyword. A keyword cannot be split by a
// comment, quoted or escaped, and is never next to an identifier character, so
// every CREATE/DROP SECRET contains a match. The match is not a parse:
// "secret" as a name, a string or in a comment matches too.
var secretKeyword = regexp.MustCompile(`(?i)\bsecret\b`)

// errClientAttach is the refusal for client ATTACH/DETACH on a locked-down
// instance.
var errClientAttach = status.Error(codes.PermissionDenied,
	"ATTACH and DETACH are managed by the server and cannot be issued by clients "+
		"(a statement other than SELECT/INSERT/UPDATE/DELETE that contains the word ATTACH or DETACH is refused)")

// attachKeyword finds the ATTACH and DETACH keywords, on the same reasoning
// as [secretKeyword].
var attachKeyword = regexp.MustCompile(`(?i)\b(attach|detach)\b`)

// checkClientStatement applies the statement policy to client SQL whose
// statement type the serving connection already reported as stmtType.
//
// On a locked-down main instance (anything but Config.Unrestricted) a client
// may not create, replace or drop a secret. The lockdown does not stop that by
// itself, and a client's secret is a way around it: an http secret's
// HTTP_PROXY, scoped to the catalog or the bucket, sends the server's own
// catalog and storage requests, with their tokens, through any host the client
// names; an s3 secret's ENDPOINT points requests for an allowed path at any
// host on the network; CREATE OR REPLACE replaces the server's own. DuckDB
// reports CREATE SECRET as a CREATE statement, like CREATE TABLE, and cannot
// prepare it when the secret type's extension is not loaded, so neither its
// statement type nor the guard's prepare can single it out. The keyword can:
// every statement that is not a plain SELECT/INSERT/UPDATE/DELETE or
// transaction control, scripts included, is refused when it contains the
// word, which errs on the side of refusing CREATE TABLE secret (…). The hot
// path never pays for it.
//
// ATTACH and DETACH are refused the same way. An ATTACH that names no secret
// still uses the server's: DuckDB picks the iceberg secret by type, so
// `ATTACH 'other_warehouse' AS x (TYPE iceberg, ENDPOINT '<the catalog>')`
// reaches every warehouse the server's catalog client may see, and attached
// databases are instance-wide, so `DETACH lake` followed by such an ATTACH AS
// lake would replace the lake for every client. The server's own ATTACH runs at
// connection boot, outside this check.
//
// Then REJECT_CLIENT_EXTENSIONS:
//
// A single INSTALL or LOAD classifies as STATEMENT_TYPE_LOAD and is refused on
// that alone. Everything else that could hide one — a multi-statement script,
// and the statement types that aren't plain reads or DML (UPDATE EXTENSIONS
// has no constant in duckdb-go) — is split and classified statement by
// statement by the guard on its own isolated instance, so a LOAD anywhere in a
// script is refused before any of the script runs. The plain SELECT/DML hot
// path never pays for the guard.
//
// SQL that the guard cannot even split is refused as a syntax error: the
// serving connection would reject it too, and "no LOAD in here" would be a
// guess about text nobody could parse.
func (s *DuckFlightSQLServer) checkClientStatement(query string, stmtType duckdb.StmtType) error {
	switch stmtType {
	case duckdb.STATEMENT_TYPE_SELECT,
		duckdb.STATEMENT_TYPE_INSERT,
		duckdb.STATEMENT_TYPE_UPDATE,
		duckdb.STATEMENT_TYPE_DELETE,
		duckdb.STATEMENT_TYPE_TRANSACTION:
		return nil
	}
	if s.lockedDown && secretKeyword.MatchString(query) {
		return errClientSecrets
	}
	if s.lockedDown && attachKeyword.MatchString(query) {
		return errClientAttach
	}
	if !s.rejectClientExtensions {
		return nil
	}
	if stmtType == duckdb.STATEMENT_TYPE_LOAD {
		return errClientExtensions
	}
	found, err := s.guard.ExtensionStatements(query)
	if err != nil {
		var pe *sqlguard.ParseError
		if errors.As(err, &pe) {
			return status.Errorf(codes.InvalidArgument, "syntax error: %s", pe.Msg)
		}
		return status.Errorf(codes.Internal, "classify statement: %s", err)
	}
	if found {
		return errClientExtensions
	}
	return nil
}

// checkWrappedProbe applies statement policy to the SQL a schema probe
// actually runs. The probe wraps client SQL in `SELECT * FROM (…) AS t LIMIT
// 0`, and SQL crafted to close that subselect turns the probe into a script
// whose leading statements duckdb-go executes. Classifying the wrapped text
// rather than the client's catches exactly that.
func (s *DuckFlightSQLServer) checkWrappedProbe(ctx context.Context, ac *engine.ArrowConn, wrapped string) error {
	if !s.rejectClientExtensions && !s.lockedDown {
		return nil
	}
	_, stmtType := ac.ClassifyStatement(ctx, wrapped)
	return s.checkClientStatement(wrapped, stmtType)
}

var (
	// errTxnAborted: the transaction is still open and the client must end it.
	errTxnAborted = status.Error(codes.FailedPrecondition,
		"current transaction is aborted by an earlier error; ROLLBACK first")
	// errTxnRolledBack: the transaction is over and its writes are gone.
	errTxnRolledBack = status.Error(codes.Aborted,
		"transaction was aborted by an earlier error and has been rolled back; nothing was committed")
)

// rollbackAbortedCommit answers a COMMIT of an invalidated transaction. DuckDB
// accepts that COMMIT without error and discards the writes, so passing it
// through would tell the client its data was committed when none of it was.
// The transaction still ends, as the client asked; a ROLLBACK that follows is
// then a skipped no-op.
func rollbackAbortedCommit(ctx context.Context, ac *engine.ArrowConn) error {
	if err := ac.RollbackAborted(ctx); err != nil {
		return status.Errorf(codes.Internal, "failed to roll back aborted transaction: %s", err)
	}
	return errTxnRolledBack
}

// statementErrorCode maps the failure of a client statement. Everything that
// fails because the transaction is already invalidated gets one code on every
// path, FailedPrecondition, as the client's next step is the same on all of
// them: ROLLBACK. Otherwise it returns fallback, so a commit-time constraint
// conflict, which leaves no transaction behind, keeps its code.
func statementErrorCode(ctx context.Context, ac *engine.ArrowConn, err error, fallback codes.Code) codes.Code {
	if failedOnAbortedTxn(ctx, ac, err) {
		return codes.FailedPrecondition
	}
	return fallback
}

// failedOnAbortedTxn reports whether err is DuckDB refusing a statement because
// the transaction on ac was already invalidated by an earlier error.
func failedOnAbortedTxn(ctx context.Context, ac *engine.ArrowConn, err error) bool {
	var duckErr *duckdb.Error
	if !errors.As(err, &duckErr) || duckErr.Type != duckdb.ErrorTypeTransaction {
		return false
	}
	state, probeErr := ac.TransactionState(ctx)
	return probeErr == nil && state == engine.TxnStateAborted
}

// clientQueryError is [queryError] for a client statement that ran on ac, with
// the same FailedPrecondition as [statementErrorCode] when it failed only
// because the transaction was already invalidated.
func clientQueryError(ctx context.Context, ac *engine.ArrowConn, prefix string, err error) error {
	if failedOnAbortedTxn(ctx, ac, err) {
		return status.Errorf(codes.FailedPrecondition, "%s: %s", prefix, err)
	}
	return queryError(prefix, err)
}

func genHandle() []byte {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return []byte(hex.EncodeToString(b))
}

// acquirePoolConn acquires a connection from p's pool, wrapping errors with
// the appropriate gRPC status code. The connection runs client SQL and then has
// no owner, so it is marked for replacement up front: nothing the SQL leaves
// behind reaches the next borrower, whether it succeeds, fails or is canceled.
// Classifying the SQL instead is not enough, because a plain SELECT can change
// settings too (`FROM enable_profiling()`).
func (s *DuckFlightSQLServer) acquirePoolConn(ctx context.Context, p *plane) (*engine.ArrowConn, error) {
	ac, err := p.sessions.Borrow(ctx)
	if err != nil {
		return nil, status.Errorf(codes.ResourceExhausted, "pool acquire: %s", err)
	}
	ac.MarkDirty()
	return ac, nil
}

// acquireConn returns a usable [engine.ArrowConn] and a release function that
// callers MUST invoke when done. The plane — main or read-only instance — is
// decided by the request's identity first ([DuckFlightSQLServer.planeFor]);
// within it, routing precedence is:
//
//  1. txnID set      → the txn's pinned conn (held by the open Flight txn).
//     The session lock (if any) is held until release().
//  2. session in ctx → the session's pinned conn, with the session lock held
//     for the lifetime of the call. Lets DuckDB-native
//     BEGIN/COMMIT/ROLLBACK, TEMP tables, SET, PRAGMA, and
//     prepared statements work the way clients expect.
//  3. otherwise      → a one-shot pool conn, replaced on release.
func (s *DuckFlightSQLServer) acquireConn(ctx context.Context, txnID string) (*engine.ArrowConn, func(), error) {
	// Which rung served the call is recorded on the caller's span rather than
	// in a span of its own: routing is a property of the request, and it is
	// the first thing to look at when a client reports that its temp table or
	// its open transaction went missing.
	reqSpan := trace.SpanFromContext(ctx)

	p, err := s.planeFor(ctx)
	if err != nil {
		return nil, nil, err
	}

	if txnID != "" {
		reqSpan.SetAttributes(
			attribute.String(attrConnSource, connSourceTransaction),
			attribute.String(attrTransactionID, txnID),
		)
		val, ok := s.openTransactions.Load(txnID)
		if !ok {
			return nil, nil, status.Error(codes.InvalidArgument, "invalid transaction handle")
		}
		// A transaction lives on the plane that began it. A read-only
		// request must not reach a read-write transaction's connection
		// (and the reverse would run unchecked SQL on the read-only one).
		if val.(*txnState).plane != p {
			return nil, nil, status.Error(codes.PermissionDenied,
				"transaction belongs to a session of a different access mode")
		}
		// Locks either the session (for session-bound transactions) or the
		// transaction's own mutex, so two RPCs carrying the same transaction
		// id can never touch the DuckDB connection concurrently.
		ts := val.(*txnState)
		ac, release, err := ts.acquire(ctx)
		if err != nil {
			return nil, nil, err
		}
		// Running this on the connection would autocommit it, outside the
		// transaction the client believes it is in.
		if ts.rolledBackOn(ac) {
			release()
			return nil, nil, errTxnRolledBack
		}
		return ac, release, nil
	}

	if sid := auth.SessionIDFromContext(ctx); sid != "" {
		reqSpan.SetAttributes(
			attribute.String(attrConnSource, connSourceSession),
			attribute.String(attrSessionID, sid),
		)
		sess, release, err := p.sessions.Acquire(ctx, sid)
		if err != nil {
			return nil, nil, err
		}
		return sess.Conn(), release, nil
	}

	reqSpan.SetAttributes(attribute.String(attrConnSource, connSourcePool))

	ctx, span := s.tracer.Start(ctx, "pool.acquire")
	defer span.End()

	ac, err := s.acquirePoolConn(ctx, p)
	if err != nil {
		return nil, nil, otelutil.Failed(span, err)
	}
	return ac, func() { p.engine.Pool.Release(ac) }, nil
}

// GetFlightInfoStatement stores the query for later execution by DoGetStatement.
// Errors (syntax, missing tables) surface at DoGet time.
func (s *DuckFlightSQLServer) GetFlightInfoStatement(
	ctx context.Context,
	cmd flightsql.StatementQuery,
	desc *flight.FlightDescriptor,
) (*flight.FlightInfo, error) {
	query := cmd.GetQuery()
	txnID := string(cmd.GetTransactionId())

	// Refused here already so the client's Execute fails, not only its
	// DoGet; DoGet checks again, for the caller that redeems the ticket.
	if err := s.checkReadOnlySQL(ctx, query); err != nil {
		return nil, err
	}

	handle := genHandle()
	s.tracker.Register(string(handle), query, txnID)

	// The handle is what ties this call to the DoGet that executes the query,
	// which arrives as a separate RPC in its own trace. Stamping it on both
	// spans is what makes the two joinable at all.
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.String(attrStatementHandle, string(handle)),
		statementAttr(ctx, query),
	)

	tkt, err := flightsql.CreateStatementQueryTicket(handle)
	if err != nil {
		s.tracker.Remove(string(handle))
		return nil, status.Errorf(codes.Internal, "failed to encode ticket: %s", err)
	}

	return &flight.FlightInfo{
		Endpoint: []*flight.FlightEndpoint{{
			Ticket: &flight.Ticket{Ticket: tkt},
		}},
		FlightDescriptor: desc,
		TotalRecords:     -1,
		TotalBytes:       -1,
	}, nil
}

// DoGetStatement retrieves the cached query and executes it via DuckDB's
// Arrow interface, streaming zero-copy record batches to the client.
func (s *DuckFlightSQLServer) DoGetStatement(
	ctx context.Context,
	cmd flightsql.StatementQueryTicket,
) (*arrow.Schema, <-chan flight.StreamChunk, error) {
	handle := string(cmd.GetStatementHandle())

	query, txnID, ok := s.tracker.Load(handle)
	if !ok {
		return nil, nil, status.Error(codes.NotFound, fmt.Sprintf("statement handle not found: %q", handle))
	}

	reqSpan := trace.SpanFromContext(ctx)
	reqSpan.SetAttributes(attribute.String(attrStatementHandle, handle))

	if err := s.checkReadOnlySQL(ctx, query); err != nil {
		s.tracker.Complete(handle)
		queryCountAdd(ctx, "error")
		return nil, nil, err
	}

	ac, release, err := s.acquireConn(ctx, txnID)
	if err != nil {
		return nil, nil, err
	}

	// If the statement is a transaction-control statement that would collide
	// with the connection's current state (BEGIN inside an existing txn, or
	// COMMIT/ROLLBACK outside one), skip it. Letting it through would either
	// abort an in-progress txn (BEGIN-in-BEGIN) or surface a confusing error
	// for a client whose intent is already satisfied.
	skip, err := s.shouldSkipTxnControl(ctx, ac, query, txnID)
	if err != nil {
		release()
		s.tracker.Complete(handle)
		queryCountAdd(ctx, "error")
		return nil, nil, err
	}
	if skip {
		release()
		s.tracker.Complete(handle)
		// No span for a statement that is deliberately not executed — but
		// silently answering an empty result to a client's BEGIN or COMMIT is
		// surprising enough that the trace should say it happened.
		reqSpan.AddEvent("txn.control.skipped", trace.WithAttributes(statementAttr(ctx, query)))
		schema := arrow.NewSchema([]arrow.Field{}, nil)
		ch := make(chan flight.StreamChunk)
		close(ch)
		queryCountAdd(ctx, "ok")
		return schema, ch, nil
	}

	var (
		queryCtx    context.Context
		queryCancel context.CancelFunc
	)
	if s.queryTimeout > 0 {
		queryCtx, queryCancel = context.WithTimeout(ctx, s.queryTimeout)
	} else {
		queryCtx, queryCancel = context.WithCancel(ctx)
	}
	// Claim the handle before executing. A CancelFlightInfo that arrived
	// while we were acquiring the connection makes this fail, so the query
	// never starts instead of running to completion behind a "canceled"
	// answer already given to the client.
	if !s.tracker.Start(handle, queryCancel) {
		queryCancel()
		release()
		queryCountAdd(ctx, "canceled")
		return nil, nil, status.Error(codes.Canceled, "query canceled")
	}

	execCtx, execSpan := s.tracer.Start(queryCtx, "statement.execute", trace.WithAttributes(
		dbSystem,
		attribute.String(attrDBOperation, "query"),
		attribute.String(attrStatementHandle, handle),
		// Set after classification, so it reflects DuckDB's own verdict on the
		// statement: a true here is why the connection will be recycled rather
		// than pooled again.
		attribute.Bool(attrConnDirty, ac.IsDirty()),
		statementAttr(ctx, query),
	))
	rdr, err := ac.Arrow.QueryContext(execCtx, query)
	if err != nil {
		otelutil.RecordError(execSpan, err)
		execSpan.End()
		// Check context state before canceling, so we can distinguish
		// external cancellation from our own cleanup cancel.
		ctxErr := queryCtx.Err()
		queryCancel()
		release()
		s.tracker.Complete(handle)
		switch ctxErr {
		case context.Canceled:
			queryCountAdd(ctx, "canceled")
			return nil, nil, status.Error(codes.Canceled, "query canceled")
		case context.DeadlineExceeded:
			queryCountAdd(ctx, "timeout")
			return nil, nil, status.Error(codes.DeadlineExceeded, "query exceeded time limit")
		}
		return nil, nil, clientQueryError(ctx, ac, "query execution error", err)
	}
	execSpan.End()

	// Delivery gets its own span: the batches are produced by the goroutine
	// below and consumed by the Flight server as it writes them to the wire,
	// so for a large result most of the wall clock a client sees is spent
	// here — after statement.execute has already ended.
	streamCtx, streamSpan := s.tracer.Start(ctx, "statement.stream", trace.WithAttributes(
		dbSystem,
		attribute.String(attrStatementHandle, handle),
	))

	metered := newMeteredReader(streamCtx, rdr, s.maxResultBytes)
	schema := metered.Schema()
	ch := make(chan flight.StreamChunk)

	start := time.Now()
	activeQueries.Add(ctx, 1)

	go func() {
		defer close(ch)
		// After the reader: it still uses the connection.
		defer release()
		defer metered.Release()
		defer queryCancel()
		defer func() {
			s.tracker.Complete(handle)
			activeQueries.Add(ctx, -1)
			queryDuration.Record(ctx, time.Since(start).Seconds())
			streamSpan.SetAttributes(
				attribute.Int64(attrRows, metered.rows),
				attribute.Int64(attrBytes, metered.bytes),
			)
			streamSpan.End()
		}()
		defer recoverStream(queryCtx, ch, streamSpan)

		for metered.Next() {
			rec := metered.RecordBatch()
			rec.Retain()
			select {
			case ch <- flight.StreamChunk{Data: rec}:
			case <-queryCtx.Done():
				// The consumer will never take this batch, so this goroutine
				// still owns the retain it just took.
				rec.Release()
				if queryCtx.Err() == context.Canceled {
					queryCountAdd(ctx, "canceled")
					// A client hanging up mid-stream is normal, so it is an
					// event on an otherwise-successful span, not an error.
					streamSpan.AddEvent("stream.canceled")
				} else {
					queryCountAdd(ctx, "timeout")
					otelutil.RecordError(streamSpan, queryCtx.Err())
				}
				return
			}
		}
		if err := metered.Err(); err != nil {
			queryCountAdd(ctx, "error")
			otelutil.RecordError(streamSpan, err)
			select {
			case ch <- flight.StreamChunk{Err: err}:
			case <-queryCtx.Done():
			}
			return
		}
		queryCountAdd(ctx, "ok")
	}()

	return schema, ch, nil
}

// DoPutCommandStatementUpdate executes a SQL update (INSERT/UPDATE/DELETE/DDL).
func (s *DuckFlightSQLServer) DoPutCommandStatementUpdate(
	ctx context.Context,
	cmd flightsql.StatementUpdate,
) (int64, error) {
	txnID := string(cmd.GetTransactionId())
	query := cmd.GetQuery()

	// A read-only caller may still send a SELECT through the update RPC
	// (some clients route everything there); the policy decides, not the RPC.
	if err := s.checkReadOnlySQL(ctx, query); err != nil {
		return 0, err
	}

	ac, release, err := s.acquireConn(ctx, txnID)
	if err != nil {
		return 0, err
	}
	defer release()

	skip, err := s.shouldSkipTxnControl(ctx, ac, query, txnID)
	if err != nil {
		return 0, err
	}
	if skip {
		trace.SpanFromContext(ctx).AddEvent("txn.control.skipped",
			trace.WithAttributes(statementAttr(ctx, query)))
		return 0, nil
	}

	ctx, span := s.tracer.Start(ctx, "statement.update", trace.WithAttributes(
		dbSystem,
		attribute.String(attrDBOperation, "update"),
		attribute.Bool(attrConnDirty, ac.IsDirty()),
		statementAttr(ctx, query),
	))
	defer span.End()

	n, err := ac.ExecContext(ctx, query)
	if err != nil {
		return 0, otelutil.Failed(span, status.Errorf(statementErrorCode(ctx, ac, err, codes.Internal), "update error: %s", err))
	}
	span.SetAttributes(attribute.Int64(attrRows, n))
	rowsAffectedAdd(ctx, opUpdate, n)
	return n, nil
}

// GetSchemaStatement returns the schema of a query without executing it.
func (s *DuckFlightSQLServer) GetSchemaStatement(
	ctx context.Context,
	cmd flightsql.StatementQuery,
	desc *flight.FlightDescriptor,
) (*flight.SchemaResult, error) {
	query := cmd.GetQuery()
	// What the probe runs is the wrapped text, so that is what the policy
	// sees: SQL crafted to close the subselect turns the probe into a script.
	probe := engine.SchemaProbe(query)
	if err := s.checkReadOnlySQL(ctx, probe); err != nil {
		return nil, err
	}

	// Use the session's conn if there is one so that session-local state
	// (search_path, temp tables, attached databases) is honored during the
	// schema probe.
	ac, release, err := s.acquireConn(ctx, string(cmd.GetTransactionId()))
	if err != nil {
		return nil, err
	}
	defer release()

	ctx, span := s.tracer.Start(ctx, "schema.probe", trace.WithAttributes(
		dbSystem,
		attribute.String(attrDBOperation, "schema"),
		statementAttr(ctx, query),
	))
	defer span.End()

	if !ac.HasProbeableSchema(ctx, query) {
		return nil, otelutil.Failed(span, status.Error(codes.InvalidArgument,
			"statement has no result schema: only queries can be described"))
	}

	// Execute with LIMIT 0 to get schema without results.
	if err := s.checkWrappedProbe(ctx, ac, probe); err != nil {
		return nil, otelutil.Failed(span, err)
	}
	rdr, err := ac.Arrow.QueryContext(ctx, probe)
	if err != nil {
		return nil, otelutil.Failed(span, clientQueryError(ctx, ac, "query error", err))
	}
	defer rdr.Release()

	schema := rdr.Schema()
	return &flight.SchemaResult{
		Schema: flight.SerializeSchema(schema, s.Alloc),
	}, nil
}

// CancelFlightInfo cancels a running or pending query.
func (s *DuckFlightSQLServer) CancelFlightInfo(
	ctx context.Context,
	req *flight.CancelFlightInfoRequest,
) (flight.CancelFlightInfoResult, error) {
	handle, err := extractStatementHandle(req)
	if err != nil {
		return flight.CancelFlightInfoResult{Status: flight.CancelStatusUnspecified}, err
	}

	cs := s.tracker.Cancel(handle)
	// The cancellation lands on a *different* trace than the query it kills —
	// this handle is the only thing that joins the two.
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.String(attrStatementHandle, handle),
		attribute.String("flight.cancel_status", cs.String()),
	)
	return flight.CancelFlightInfoResult{Status: cs}, nil
}

// extractStatementHandle unmarshals the ticket from a CancelFlightInfoRequest
// to recover the statement handle string.
func extractStatementHandle(req *flight.CancelFlightInfoRequest) (string, error) {
	if req.Info == nil || len(req.Info.Endpoint) == 0 || req.Info.Endpoint[0].Ticket == nil {
		return "", status.Error(codes.InvalidArgument, "missing ticket in cancel request")
	}

	tkt, err := flightsql.GetStatementQueryTicket(req.Info.Endpoint[0].Ticket)
	if err != nil {
		return "", status.Errorf(codes.InvalidArgument, "failed to decode statement handle: %s", err)
	}

	return string(tkt.GetStatementHandle()), nil
}

// PollFlightInfoStatement registers the query and returns a ready-to-consume PollInfo.
// Since DuckFlight uses synchronous execution, the query is immediately ready for DoGet.
func (s *DuckFlightSQLServer) PollFlightInfoStatement(
	ctx context.Context,
	cmd flightsql.StatementQuery,
	desc *flight.FlightDescriptor,
) (*flight.PollInfo, error) {
	query := cmd.GetQuery()
	txnID := string(cmd.GetTransactionId())

	// Refused here already so the client's Execute fails, not only its
	// DoGet; DoGet checks again, for the caller that redeems the ticket.
	if err := s.checkReadOnlySQL(ctx, query); err != nil {
		return nil, err
	}

	handle := genHandle()
	s.tracker.Register(string(handle), query, txnID)

	trace.SpanFromContext(ctx).SetAttributes(
		attribute.String(attrStatementHandle, string(handle)),
		statementAttr(ctx, query),
	)

	tkt, err := flightsql.CreateStatementQueryTicket(handle)
	if err != nil {
		s.tracker.Remove(string(handle))
		return nil, status.Errorf(codes.Internal, "failed to encode ticket: %s", err)
	}

	info := &flight.FlightInfo{
		Endpoint: []*flight.FlightEndpoint{{
			Ticket: &flight.Ticket{Ticket: tkt},
		}},
		FlightDescriptor: desc,
		TotalRecords:     -1,
		TotalBytes:       -1,
	}

	return &flight.PollInfo{
		Info:             info,
		FlightDescriptor: nil, // nil means query is complete / ready for DoGet
	}, nil
}

// qualifiedTableName builds a fully-qualified, quoted table name from optional
// catalog/schema and required table parts.
func qualifiedTableName(catalog, schema, table string) string {
	var parts []string
	if catalog != "" {
		parts = append(parts, `"`+strings.ReplaceAll(catalog, `"`, `""`)+`"`)
	}
	if schema != "" {
		parts = append(parts, `"`+strings.ReplaceAll(schema, `"`, `""`)+`"`)
	}
	parts = append(parts, `"`+strings.ReplaceAll(table, `"`, `""`)+`"`)
	return strings.Join(parts, ".")
}

// nextBatch adapts a MessageReader to [engine.ArrowConn.Ingest].
func nextBatch(rdr flight.MessageReader) func() (arrow.RecordBatch, error) {
	return func() (arrow.RecordBatch, error) {
		if rdr.Next() {
			return rdr.RecordBatch(), nil
		}
		if err := rdr.Err(); err != nil {
			return nil, status.Errorf(codes.Internal, "reading ingest stream: %s", err)
		}
		return nil, nil
	}
}

// ingestError keeps the status of an error that already has one (the
// stream's) and makes one for DuckDB's.
func ingestError(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	return queryError("ingest error", err)
}

// DoPutCommandStatementIngest handles bulk ingestion of Arrow record batches
// into a target table through DuckDB's query appender ([engine.ArrowConn.Ingest]).
func (s *DuckFlightSQLServer) DoPutCommandStatementIngest(
	ctx context.Context,
	cmd flightsql.StatementIngest,
	rdr flight.MessageReader,
) (ingested int64, err error) {
	if err := refuseReadOnly(ctx, "bulk ingestion"); err != nil {
		return 0, err
	}
	table := cmd.GetTable()
	if table == "" {
		return 0, status.Error(codes.InvalidArgument, "table name is required for ingestion")
	}

	opts := cmd.GetTableDefinitionOptions()
	if opts == nil {
		return 0, status.Error(codes.InvalidArgument, "table definition options are required")
	}

	ac, release, err := s.acquireConn(ctx, string(cmd.GetTransactionId()))
	if err != nil {
		return 0, err
	}
	defer release()

	target := qualifiedTableName(cmd.GetCatalog(), cmd.GetSchema(), table)
	insertSQL := fmt.Sprintf("INSERT INTO %s SELECT * FROM %s", target, engine.IngestRows)

	// Ingestion is the one path whose duration is driven by the client's
	// upload rate rather than by DuckDB, so it is worth separating from the
	// enclosing RPC span. The target table is a schema name, not user data.
	ctx, span := s.tracer.Start(ctx, "statement.ingest", trace.WithAttributes(
		dbSystem,
		attribute.String(attrDBOperation, "ingest"),
		attribute.String("db.collection.name", target),
	))
	// Named results, so the rows are recorded even on the partial-failure
	// paths: Ingest returns what it managed to write alongside its error,
	// and in autocommit those rows are committed whether or not the stream
	// finished.
	defer func() {
		span.SetAttributes(attribute.Int64(attrRows, ingested))
		rowsAffectedAdd(ctx, opIngest, ingested)
		otelutil.RecordError(span, err)
		span.End()
	}()

	// A schema-only stream still creates the table, so it is created from
	// the stream's schema rather than from its first batch.
	schema := rdr.Schema()
	if schema == nil {
		return 0, status.Error(codes.InvalidArgument, "ingest stream has no schema")
	}

	create := opts.GetIfNotExist() == flightsql.TableDefinitionOptionsTableNotExistOptionCreate
	var cols string
	if create {
		// Worked out before REPLACE drops the table, so a schema DuckDB
		// can't read leaves it alone. (A CREATE that fails afterwards, a
		// type the catalog refuses for one, still finds it dropped.)
		if cols, err = ac.ColumnDefs(schema); err != nil {
			return 0, ingestError(err)
		}
	}

	// Handle REPLACE: drop the existing table so it gets re-created from the stream schema.
	if opts.GetIfExists() == flightsql.TableDefinitionOptionsTableExistsOptionReplace {
		if _, err := ac.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", target)); err != nil {
			return 0, status.Errorf(codes.Internal, "drop table for replace: %s", err)
		}
	}

	if create {
		if _, err := ac.ExecContext(ctx, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)", target, cols)); err != nil {
			return 0, queryError("ingest error", err)
		}
	}

	ingested, err = ac.Ingest(ctx, schema, insertSQL, nextBatch(rdr))
	if err != nil {
		return ingested, ingestError(err)
	}
	return ingested, nil
}
