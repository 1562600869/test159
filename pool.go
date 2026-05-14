package dbpool

import (
	"context"
	"database/sql"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type PoolConfig struct {
	MinIdleConns        int
	MaxOpenConns        int
	ConnMaxLifetime     time.Duration
	ConnMaxIdleTime     time.Duration
	HealthCheckInterval time.Duration
	SlowQueryThreshold  time.Duration
}

type PoolStats struct {
	OpenConnections    int
	IdleConnections    int
	InUseConnections   int
	WaitCount          int64
	WaitDuration       time.Duration
	MaxIdleClosed      int64
	MaxLifetimeClosed  int64
}

type Pool struct {
	db     *sql.DB
	config PoolConfig
	tracer *QueryTracer
	mu     sync.RWMutex
	stopCh chan struct{}
}

func NewPool(dataSourceName string, config PoolConfig, tracer *QueryTracer) (*Pool, error) {
	var db *sql.DB
	var err error

	if tracer != nil {
		driverName := "sqlite3-trace-" + dataSourceName
		if !isDriverRegistered(driverName) {
			sql.Register(driverName, &wrappedDriver{
				original: &sqlite3Driver{},
				tracer:   tracer,
			})
		}
		db, err = sql.Open(driverName, dataSourceName)
	} else {
		db, err = sql.Open("sqlite3", dataSourceName)
	}

	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(config.MaxOpenConns)
	db.SetMaxIdleConns(config.MinIdleConns)
	db.SetConnMaxLifetime(config.ConnMaxLifetime)
	db.SetConnMaxIdleTime(config.ConnMaxIdleTime)

	pool := &Pool{
		db:     db,
		config: config,
		tracer: tracer,
		stopCh: make(chan struct{}),
	}

	if config.HealthCheckInterval > 0 {
		go pool.startHealthCheck()
	}

	return pool, nil
}

var registeredDrivers sync.Map

func isDriverRegistered(name string) bool {
	_, ok := registeredDrivers.Load(name)
	if !ok {
		registeredDrivers.Store(name, true)
	}
	return ok
}

func (p *Pool) startHealthCheck() {
	ticker := time.NewTicker(p.config.HealthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = p.db.PingContext(ctx)
			cancel()
		case <-p.stopCh:
			return
		}
	}
}

func (p *Pool) GetDB() *sql.DB {
	return p.db
}

func (p *Pool) Stats() PoolStats {
	p.mu.RLock()
	defer p.mu.RUnlock()
	
	sqlStats := p.db.Stats()
	return PoolStats{
		OpenConnections:  sqlStats.OpenConnections,
		IdleConnections:  sqlStats.Idle,
		InUseConnections: sqlStats.InUse,
		WaitCount:        sqlStats.WaitCount,
		WaitDuration:     sqlStats.WaitDuration,
		MaxIdleClosed:    sqlStats.MaxIdleClosed,
		MaxLifetimeClosed: sqlStats.MaxLifetimeClosed,
	}
}

func (p *Pool) Close() error {
	close(p.stopCh)
	return p.db.Close()
}

func (p *Pool) PingContext(ctx context.Context) error {
	return p.db.PingContext(ctx)
}
