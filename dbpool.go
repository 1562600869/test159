package dbpool

import (
	"context"
	"database/sql"
	"time"
)

type DBPool struct {
	pool   *Pool
	tracer *QueryTracer
}

type Config struct {
	MinIdleConns        int
	MaxOpenConns        int
	ConnMaxLifetime     time.Duration
	ConnMaxIdleTime     time.Duration
	HealthCheckInterval time.Duration
	SlowQueryThreshold  time.Duration
}

func NewDBPool(dataSourceName string, config Config) (*DBPool, error) {
	tracer := NewQueryTracer(config.SlowQueryThreshold)
	
	poolConfig := PoolConfig{
		MinIdleConns:        config.MinIdleConns,
		MaxOpenConns:        config.MaxOpenConns,
		ConnMaxLifetime:     config.ConnMaxLifetime,
		ConnMaxIdleTime:     config.ConnMaxIdleTime,
		HealthCheckInterval: config.HealthCheckInterval,
		SlowQueryThreshold:  config.SlowQueryThreshold,
	}
	
	pool, err := NewPool(dataSourceName, poolConfig, tracer)
	if err != nil {
		return nil, err
	}
	
	return &DBPool{
		pool:   pool,
		tracer: tracer,
	}, nil
}

func (dp *DBPool) GetPool() *Pool {
	return dp.pool
}

func (dp *DBPool) GetTracer() *QueryTracer {
	return dp.tracer
}

func (dp *DBPool) GetDB() *sql.DB {
	return dp.pool.GetDB()
}

func (dp *DBPool) Stats() PoolStats {
	return dp.pool.Stats()
}

func (dp *DBPool) QueryStats() []QueryStats {
	return dp.tracer.GetQueryStats()
}

func (dp *DBPool) SlowQueries(topN int) []QueryRecord {
	return dp.tracer.GetSlowQueries(topN)
}

func (dp *DBPool) Close() error {
	return dp.pool.Close()
}

func (dp *DBPool) PingContext(ctx context.Context) error {
	return dp.pool.PingContext(ctx)
}

func (dp *DBPool) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	return dp.pool.GetDB().ExecContext(ctx, query, args...)
}

func (dp *DBPool) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	return dp.pool.GetDB().QueryContext(ctx, query, args...)
}

func (dp *DBPool) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	return dp.pool.GetDB().QueryRowContext(ctx, query, args...)
}
