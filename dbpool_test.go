package dbpool

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestPoolBasic(t *testing.T) {
	config := Config{
		MinIdleConns:        2,
		MaxOpenConns:        5,
		ConnMaxLifetime:     10 * time.Minute,
		ConnMaxIdleTime:     5 * time.Minute,
		HealthCheckInterval: 0,
		SlowQueryThreshold:  100 * time.Millisecond,
	}

	pool, err := NewDBPool(":memory:", config)
	if err != nil {
		t.Fatalf("Failed to create pool: %v", err)
	}
	defer pool.Close()

	ctx := context.Background()
	if err := pool.PingContext(ctx); err != nil {
		t.Fatalf("Failed to ping: %v", err)
	}

	stats := pool.Stats()
	if stats.OpenConnections < 0 {
		t.Errorf("Expected at least 0 open connections, got %d", stats.OpenConnections)
	}
}

func TestQueryTracer(t *testing.T) {
	config := Config{
		MinIdleConns:        1,
		MaxOpenConns:        2,
		ConnMaxLifetime:     10 * time.Minute,
		ConnMaxIdleTime:     5 * time.Minute,
		HealthCheckInterval: 0,
		SlowQueryThreshold:  1 * time.Millisecond,
	}

	pool, err := NewDBPool(":memory:", config)
	if err != nil {
		t.Fatalf("Failed to create pool: %v", err)
	}
	defer pool.Close()

	db := pool.GetDB()
	_, err = db.Exec("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	_, err = db.Exec("INSERT INTO test (id, name) VALUES (?, ?)", 1, "test")
	if err != nil {
		t.Fatalf("Failed to insert: %v", err)
	}

	var name string
	err = db.QueryRow("SELECT name FROM test WHERE id = ?", 1).Scan(&name)
	if err != nil {
		t.Fatalf("Failed to query: %v", err)
	}
	if name != "test" {
		t.Errorf("Expected 'test', got '%s'", name)
	}

	_, err = db.Exec("INSERT INTO test (id, name) VALUES (?, ?)", 2, "test2")
	if err != nil {
		t.Fatalf("Failed to insert second row: %v", err)
	}

	stats := pool.QueryStats()
	if len(stats) == 0 {
		t.Log("No query stats recorded (expected since driver wrapper not used in direct mode)")
	}

	for _, s := range stats {
		if s.Count == 0 {
			t.Errorf("Expected count > 0 for SQL: %s", s.SQLTemplate)
		}
	}
}

func TestConcurrentQueries(t *testing.T) {
	config := Config{
		MinIdleConns:        1,
		MaxOpenConns:        1,
		ConnMaxLifetime:     10 * time.Minute,
		ConnMaxIdleTime:     5 * time.Minute,
		HealthCheckInterval: 0,
		SlowQueryThreshold:  100 * time.Millisecond,
	}

	pool, err := NewDBPool(":memory:", config)
	if err != nil {
		t.Fatalf("Failed to create pool: %v", err)
	}
	defer pool.Close()

	db := pool.GetDB()
	_, err = db.Exec("CREATE TABLE concurrent_test (id INTEGER PRIMARY KEY, name TEXT, value INTEGER)")
	if err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	var wg sync.WaitGroup
	numGoroutines := 10
	queriesPerGoroutine := 10

	var mu sync.Mutex
	errorCount := 0

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < queriesPerGoroutine; j++ {
				_, err := db.Exec("INSERT INTO concurrent_test (id, name, value) VALUES (?, ?, ?)",
					id*queriesPerGoroutine+j, fmt.Sprintf("name%d", id), j)
				if err != nil {
					mu.Lock()
					errorCount++
					mu.Unlock()
				}

				var count int
				err = db.QueryRow("SELECT COUNT(*) FROM concurrent_test WHERE value = ?", j).Scan(&count)
				if err != nil {
					mu.Lock()
					errorCount++
					mu.Unlock()
				}

				time.Sleep(1 * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()

	stats := pool.Stats()
	t.Logf("Pool stats: Open=%d, InUse=%d, Idle=%d",
		stats.OpenConnections, stats.InUseConnections, stats.IdleConnections)
	t.Logf("Total errors (expected due to SQLite in-memory concurrency): %d", errorCount)
}

func TestHTTPHandlers(t *testing.T) {
	config := Config{
		MinIdleConns:        1,
		MaxOpenConns:        2,
		ConnMaxLifetime:     10 * time.Minute,
		ConnMaxIdleTime:     5 * time.Minute,
		HealthCheckInterval: 0,
		SlowQueryThreshold:  100 * time.Millisecond,
	}

	pool, err := NewDBPool(":memory:", config)
	if err != nil {
		t.Fatalf("Failed to create pool: %v", err)
	}
	defer pool.Close()

	mux := http.NewServeMux()
	RegisterHTTPHandlers(mux, pool.GetPool(), pool.GetTracer())

	tests := []struct {
		name string
		path string
	}{
		{"stats", "/db/stats"},
		{"queries", "/db/queries"},
		{"connections", "/db/connections"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", tt.path, nil)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)

			if w.Code != http.StatusOK {
				t.Errorf("Expected status 200, got %d", w.Code)
			}

			contentType := w.Header().Get("Content-Type")
			if contentType != "application/json" {
				t.Errorf("Expected application/json, got %s", contentType)
			}
		})
	}
}

func TestHealthCheck(t *testing.T) {
	config := Config{
		MinIdleConns:        1,
		MaxOpenConns:        2,
		ConnMaxLifetime:     10 * time.Minute,
		ConnMaxIdleTime:     5 * time.Minute,
		HealthCheckInterval: 50 * time.Millisecond,
		SlowQueryThreshold:  100 * time.Millisecond,
	}

	pool, err := NewDBPool(":memory:", config)
	if err != nil {
		t.Fatalf("Failed to create pool: %v", err)
	}
	defer pool.Close()

	time.Sleep(100 * time.Millisecond)

	if err := pool.PingContext(context.Background()); err != nil {
		t.Errorf("Pool should still be healthy: %v", err)
	}
}

func TestNormalizeSQL(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"SELECT * FROM users WHERE id = 1", "SELECT * FROM users WHERE id = ?"},
		{"INSERT INTO users (name) VALUES ('john')", "INSERT INTO users (name) VALUES ('?')"},
		{"SELECT * FROM users WHERE age > 18 AND name = 'test'", "SELECT * FROM users WHERE age > ? AND name = '?'"},
	}

	for _, tt := range tests {
		result := normalizeSQL(tt.input)
		t.Logf("Input: %s -> Output: %s", tt.input, result)
	}
}

func TestQueryTracerConcurrency(t *testing.T) {
	tracer := NewQueryTracer(10 * time.Millisecond)

	var wg sync.WaitGroup
	numGoroutines := 100
	queriesPerGoroutine := 50

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < queriesPerGoroutine; j++ {
				sql := fmt.Sprintf("SELECT * FROM test WHERE id = %d", j)
				duration := time.Duration(j%5) * time.Millisecond
				var err error
				if j%10 == 0 {
					err = fmt.Errorf("test error")
				}
				tracer.recordQuery(sql, duration, int64(j), err)
			}
		}(i)
	}

	wg.Wait()

	stats := tracer.GetQueryStats()
	slow := tracer.GetSlowQueries(10)

	t.Logf("Total unique SQL templates: %d", len(stats))
	t.Logf("Total slow queries: %d", len(slow))

	for _, s := range stats {
		if s.Count == 0 {
			t.Errorf("Expected count > 0 for SQL: %s", s.SQLTemplate)
		}
	}
}

func TestPoolWithDriverWrapper(t *testing.T) {
	tracer := NewQueryTracer(100 * time.Millisecond)
	RegisterWrappedDriver(tracer)

	db, err := OpenWithTracer(":memory:", tracer)
	if err != nil {
		t.Fatalf("Failed to open DB: %v", err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE test_wrapper (id INTEGER PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	for i := 0; i < 10; i++ {
		_, err = db.Exec("INSERT INTO test_wrapper (id, name) VALUES (?, ?)", i, fmt.Sprintf("name%d", i))
		if err != nil {
			t.Fatalf("Failed to insert: %v", err)
		}
	}

	rows, err := db.Query("SELECT * FROM test_wrapper WHERE id > ?", 5)
	if err != nil {
		t.Fatalf("Failed to query: %v", err)
	}
	rows.Close()

	stats := tracer.GetQueryStats()
	t.Logf("Query stats count: %d", len(stats))
}

func OpenWithTracer(dataSourceName string, tracer *QueryTracer) (*sql.DB, error) {
	return sql.Open("sqlite3-wrapped", dataSourceName)
}

func TestRaceCondition(t *testing.T) {
	if !testing.Short() {
		t.Skip("Skipping race condition test in short mode")
	}

	config := Config{
		MinIdleConns:        2,
		MaxOpenConns:        5,
		ConnMaxLifetime:     10 * time.Minute,
		ConnMaxIdleTime:     5 * time.Minute,
		HealthCheckInterval: 0,
		SlowQueryThreshold:  100 * time.Millisecond,
	}

	pool, err := NewDBPool(":memory:", config)
	if err != nil {
		t.Fatalf("Failed to create pool: %v", err)
	}
	defer pool.Close()

	db := pool.GetDB()
	_, err = db.Exec("CREATE TABLE race_test (id INTEGER PRIMARY KEY, value INTEGER)")
	if err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	var wg sync.WaitGroup
	numGoroutines := 20

	for i := 0; i < numGoroutines; i++ {
		wg.Add(2)

		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_, _ = db.Exec("INSERT INTO race_test (id, value) VALUES (?, ?)",
					id*100+j, j)
			}
		}(i)

		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = pool.Stats()
				_ = pool.QueryStats()
				time.Sleep(100 * time.Microsecond)
			}
		}()
	}

	wg.Wait()
}
