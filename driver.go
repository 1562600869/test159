package dbpool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"log"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

type QueryRecord struct {
	SQL          string
	Duration     time.Duration
	RowsAffected int64
	Error        error
	CallStack    []uintptr
	Timestamp    time.Time
}

type QueryStats struct {
	SQLTemplate   string
	Count         int64
	TotalDuration time.Duration
	AvgDuration   time.Duration
	P99Duration   time.Duration
	ErrorCount    int64
	ErrorRate     float64
	Durations     []time.Duration
}

type wrappedDriver struct {
	original driver.Driver
	tracer   *QueryTracer
}

type wrappedConn struct {
	original driver.Conn
	tracer   *QueryTracer
}

type wrappedStmt struct {
	original driver.Stmt
	tracer   *QueryTracer
	sql      string
}

type wrappedTx struct {
	original driver.Tx
	tracer   *QueryTracer
}

type QueryTracer struct {
	records          []QueryRecord
	stats            map[string]*QueryStats
	slowQueryThreshold time.Duration
	mu               sync.RWMutex
	maxRecords       int
}

func NewQueryTracer(slowQueryThreshold time.Duration) *QueryTracer {
	return &QueryTracer{
		stats:            make(map[string]*QueryStats),
		slowQueryThreshold: slowQueryThreshold,
		maxRecords:       1000,
	}
}

func normalizeSQL(sql string) string {
	sql = strings.TrimSpace(sql)
	upperSQL := strings.ToUpper(sql)
	
	whereIdx := strings.Index(upperSQL, "WHERE")
	valuesIdx := strings.Index(upperSQL, "VALUES")
	
	if whereIdx == -1 && valuesIdx == -1 {
		return sql
	}
	
	prefix := sql
	suffix := ""
	replaceStart := 0
	
	if whereIdx != -1 && valuesIdx != -1 {
		if whereIdx < valuesIdx {
			replaceStart = whereIdx + 5
		} else {
			replaceStart = valuesIdx + 6
		}
	} else if whereIdx != -1 {
		replaceStart = whereIdx + 5
	} else {
		replaceStart = valuesIdx + 6
	}
	
	prefix = sql[:replaceStart]
	suffix = sql[replaceStart:]
	
	suffix = replaceLiteralsInSuffix(suffix)
	
	return prefix + suffix
}

func replaceLiteralsInSuffix(s string) string {
	reStr := regexp.MustCompile(`'[^']*'`)
	s = reStr.ReplaceAllString(s, "?")
	
	reNum := regexp.MustCompile(`\b\d+(\.\d+)?\b`)
	s = reNum.ReplaceAllString(s, "?")
	
	return s
}

func findUserCodeSkip(skipStart int) int {
	for skip := skipStart; skip < 50; skip++ {
		pc, file, _, ok := runtime.Caller(skip)
		if !ok {
			break
		}
		fn := runtime.FuncForPC(pc)
		if fn == nil {
			continue
		}
		if !strings.Contains(file, "dbpool") && !strings.Contains(fn.Name(), "dbpool") {
			return skip
		}
	}
	return skipStart
}

func (t *QueryTracer) recordQuery(sql string, duration time.Duration, rowsAffected int64, err error) {
	sqlTemplate := normalizeSQL(sql)
	
	skip := findUserCodeSkip(1)
	callers := make([]uintptr, 32)
	n := runtime.Callers(skip, callers)
	callStack := callers[:n]
	
	record := QueryRecord{
		SQL:          sql,
		Duration:     duration,
		RowsAffected: rowsAffected,
		Error:        err,
		CallStack:    callStack,
		Timestamp:    time.Now(),
	}
	
	t.mu.Lock()
	defer t.mu.Unlock()
	
	t.records = append(t.records, record)
	if len(t.records) > t.maxRecords {
		t.records = t.records[1:]
	}
	
	stats, ok := t.stats[sqlTemplate]
	if !ok {
		stats = &QueryStats{
			SQLTemplate: sqlTemplate,
			Durations:   make([]time.Duration, 0, 100),
		}
		t.stats[sqlTemplate] = stats
	}
	
	stats.Count++
	stats.TotalDuration += duration
	stats.AvgDuration = stats.TotalDuration / time.Duration(stats.Count)
	stats.Durations = append(stats.Durations, duration)
	
	if len(stats.Durations) > 1000 {
		stats.Durations = stats.Durations[1:]
	}
	
	if err != nil {
		stats.ErrorCount++
	}
	if stats.Count > 0 {
		stats.ErrorRate = float64(stats.ErrorCount) / float64(stats.Count)
	}
	
	if len(stats.Durations) > 0 {
		sorted := make([]time.Duration, len(stats.Durations))
		copy(sorted, stats.Durations)
		sort.Slice(sorted, func(i, j int) bool {
			return sorted[i] < sorted[j]
		})
		p99Index := int(float64(len(sorted)) * 0.99)
		if p99Index >= len(sorted) {
			p99Index = len(sorted) - 1
		}
		stats.P99Duration = sorted[p99Index]
	}
	
	if t.slowQueryThreshold > 0 && duration > t.slowQueryThreshold {
		t.logSlowQuery(record)
	}
}

func (t *QueryTracer) logSlowQuery(record QueryRecord) {
	frames := runtime.CallersFrames(record.CallStack)
	var stackTrace strings.Builder
	for {
		frame, more := frames.Next()
		if !more {
			break
		}
		stackTrace.WriteString("  ")
		stackTrace.WriteString(frame.Function)
		stackTrace.WriteString(" @ ")
		stackTrace.WriteString(frame.File)
		stackTrace.WriteString(":")
		stackTrace.WriteString(fmt.Sprintf("%d", frame.Line))
		stackTrace.WriteString("\n")
	}
	
	log.Printf("[SLOW QUERY] Duration: %v, SQL: %s, RowsAffected: %d, Error: %v\nCall Stack:\n%s",
		record.Duration, record.SQL, record.RowsAffected, record.Error, stackTrace.String())
}

func (t *QueryTracer) GetQueryStats() []QueryStats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	
	result := make([]QueryStats, 0, len(t.stats))
	for _, s := range t.stats {
		result = append(result, *s)
	}
	return result
}

func (t *QueryTracer) GetSlowQueries(topN int) []QueryRecord {
	t.mu.RLock()
	defer t.mu.RUnlock()
	
	slow := make([]QueryRecord, 0, len(t.records))
	for _, r := range t.records {
		if t.slowQueryThreshold > 0 && r.Duration > t.slowQueryThreshold {
			slow = append(slow, r)
		}
	}
	
	sort.Slice(slow, func(i, j int) bool {
		return slow[i].Duration > slow[j].Duration
	})
	
	if topN > 0 && len(slow) > topN {
		slow = slow[:topN]
	}
	return slow
}

func (d *wrappedDriver) Open(name string) (driver.Conn, error) {
	conn, err := d.original.Open(name)
	if err != nil {
		return nil, err
	}
	return &wrappedConn{original: conn, tracer: d.tracer}, nil
}

func (c *wrappedConn) Prepare(query string) (driver.Stmt, error) {
	stmt, err := c.original.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &wrappedStmt{original: stmt, tracer: c.tracer, sql: query}, nil
}

func (c *wrappedConn) Close() error {
	return c.original.Close()
}

func (c *wrappedConn) Begin() (driver.Tx, error) {
	tx, err := c.original.Begin()
	if err != nil {
		return nil, err
	}
	return &wrappedTx{original: tx, tracer: c.tracer}, nil
}

func (c *wrappedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if connCtx, ok := c.original.(driver.ConnBeginTx); ok {
		tx, err := connCtx.BeginTx(ctx, opts)
		if err != nil {
			return nil, err
		}
		return &wrappedTx{original: tx, tracer: c.tracer}, nil
	}
	return c.Begin()
}

func (c *wrappedConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if connCtx, ok := c.original.(driver.ConnPrepareContext); ok {
		stmt, err := connCtx.PrepareContext(ctx, query)
		if err != nil {
			return nil, err
		}
		return &wrappedStmt{original: stmt, tracer: c.tracer, sql: query}, nil
	}
	return c.Prepare(query)
}

func (c *wrappedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	start := time.Now()
	var result driver.Result
	var err error
	
	if execCtx, ok := c.original.(driver.ExecerContext); ok {
		result, err = execCtx.ExecContext(ctx, query, args)
	} else if execer, ok := c.original.(driver.Execer); ok {
		values := make([]driver.Value, len(args))
		for i, arg := range args {
			values[i] = arg.Value
		}
		result, err = execer.Exec(query, values)
	}
	
	duration := time.Since(start)
	rowsAffected := int64(0)
	if result != nil {
		rowsAffected, _ = result.RowsAffected()
	}
	c.tracer.recordQuery(query, duration, rowsAffected, err)
	return result, err
}

func (c *wrappedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	start := time.Now()
	var rows driver.Rows
	var err error
	
	if queryCtx, ok := c.original.(driver.QueryerContext); ok {
		rows, err = queryCtx.QueryContext(ctx, query, args)
	} else if queryer, ok := c.original.(driver.Queryer); ok {
		values := make([]driver.Value, len(args))
		for i, arg := range args {
			values[i] = arg.Value
		}
		rows, err = queryer.Query(query, values)
	}
	
	duration := time.Since(start)
	c.tracer.recordQuery(query, duration, 0, err)
	return rows, err
}

func (s *wrappedStmt) Close() error {
	return s.original.Close()
}

func (s *wrappedStmt) NumInput() int {
	return s.original.NumInput()
}

func (s *wrappedStmt) Exec(args []driver.Value) (driver.Result, error) {
	start := time.Now()
	result, err := s.original.Exec(args)
	duration := time.Since(start)
	rowsAffected := int64(0)
	if result != nil {
		rowsAffected, _ = result.RowsAffected()
	}
	s.tracer.recordQuery(s.sql, duration, rowsAffected, err)
	return result, err
}

func (s *wrappedStmt) Query(args []driver.Value) (driver.Rows, error) {
	start := time.Now()
	rows, err := s.original.Query(args)
	duration := time.Since(start)
	s.tracer.recordQuery(s.sql, duration, 0, err)
	return rows, err
}

func (s *wrappedStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	start := time.Now()
	var result driver.Result
	var err error
	
	if stmtCtx, ok := s.original.(driver.StmtExecContext); ok {
		result, err = stmtCtx.ExecContext(ctx, args)
	} else {
		values := make([]driver.Value, len(args))
		for i, arg := range args {
			values[i] = arg.Value
		}
		result, err = s.original.Exec(values)
	}
	
	duration := time.Since(start)
	rowsAffected := int64(0)
	if result != nil {
		rowsAffected, _ = result.RowsAffected()
	}
	s.tracer.recordQuery(s.sql, duration, rowsAffected, err)
	return result, err
}

func (s *wrappedStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	start := time.Now()
	var rows driver.Rows
	var err error
	
	if stmtCtx, ok := s.original.(driver.StmtQueryContext); ok {
		rows, err = stmtCtx.QueryContext(ctx, args)
	} else {
		values := make([]driver.Value, len(args))
		for i, arg := range args {
			values[i] = arg.Value
		}
		rows, err = s.original.Query(values)
	}
	
	duration := time.Since(start)
	s.tracer.recordQuery(s.sql, duration, 0, err)
	return rows, err
}

func (tx *wrappedTx) Commit() error {
	return tx.original.Commit()
}

func (tx *wrappedTx) Rollback() error {
	return tx.original.Rollback()
}

func init() {
}

func RegisterWrappedDriver(tracer *QueryTracer) {
	sql.Register("sqlite3-wrapped", &wrappedDriver{
		original: &sqlite3Driver{},
		tracer:   tracer,
	})
}

type sqlite3Driver struct{}

func (d *sqlite3Driver) Open(name string) (driver.Conn, error) {
	db, err := sql.Open("sqlite3", name)
	if err != nil {
		return nil, err
	}
	conn, err := db.Driver().Open(name)
	if err != nil {
		db.Close()
		return nil, err
	}
	db.Close()
	return conn, nil
}
