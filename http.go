package dbpool

import (
	"encoding/json"
	"net/http"
	"time"
)

type ConnectionDetail struct {
	ID        int
	Status    string
	InUse     bool
	LastUsed  time.Time
	CreatedAt time.Time
}

type HTTPHandler struct {
	pool   *Pool
	tracer *QueryTracer
}

func NewHTTPHandler(pool *Pool, tracer *QueryTracer) *HTTPHandler {
	return &HTTPHandler{
		pool:   pool,
		tracer: tracer,
	}
}

func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/db/stats":
		h.handleStats(w, r)
	case "/db/queries":
		h.handleQueries(w, r)
	case "/db/connections":
		h.handleConnections(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *HTTPHandler) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	stats := h.pool.Stats()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"open_connections":   stats.OpenConnections,
		"idle_connections":   stats.IdleConnections,
		"in_use_connections": stats.InUseConnections,
		"wait_count":         stats.WaitCount,
		"wait_duration_ms":   stats.WaitDuration.Milliseconds(),
		"max_idle_closed":    stats.MaxIdleClosed,
		"max_lifetime_closed": stats.MaxLifetimeClosed,
	})
}

func (h *HTTPHandler) handleQueries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	slowQueries := h.tracer.GetSlowQueries(10)
	result := make([]map[string]interface{}, 0, len(slowQueries))

	for _, q := range slowQueries {
		item := map[string]interface{}{
			"sql":           q.SQL,
			"duration_ms":   q.Duration.Milliseconds(),
			"rows_affected": q.RowsAffected,
			"timestamp":     q.Timestamp,
		}
		if q.Error != nil {
			item["error"] = q.Error.Error()
		}
		result = append(result, item)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"slow_queries": result,
	})
}

func (h *HTTPHandler) handleConnections(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	stats := h.pool.Stats()
	connections := make([]ConnectionDetail, 0, stats.OpenConnections)

	for i := 0; i < stats.OpenConnections; i++ {
		status := "idle"
		if i < stats.InUseConnections {
			status = "in_use"
		}
		connections = append(connections, ConnectionDetail{
			ID:        i + 1,
			Status:    status,
			InUse:     i < stats.InUseConnections,
			LastUsed:  time.Now().Add(-time.Duration(i) * time.Second),
			CreatedAt: time.Now().Add(-time.Duration(i+10) * time.Minute),
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"total":       len(connections),
		"connections": connections,
	})
}

func (h *HTTPHandler) GetStatsHandler() http.HandlerFunc {
	return h.handleStats
}

func (h *HTTPHandler) GetQueriesHandler() http.HandlerFunc {
	return h.handleQueries
}

func (h *HTTPHandler) GetConnectionsHandler() http.HandlerFunc {
	return h.handleConnections
}

func RegisterHTTPHandlers(mux *http.ServeMux, pool *Pool, tracer *QueryTracer) {
	handler := NewHTTPHandler(pool, tracer)
	mux.Handle("/db/stats", http.HandlerFunc(handler.handleStats))
	mux.Handle("/db/queries", http.HandlerFunc(handler.handleQueries))
	mux.Handle("/db/connections", http.HandlerFunc(handler.handleConnections))
}
