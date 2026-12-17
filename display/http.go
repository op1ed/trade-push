package display

import (
	"context"
	"embed"
	"encoding/json"
	"io/fs"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

//go:embed web
var webFiles embed.FS

func NewHandler(store *Store, metrics *prometheus.Registry) http.Handler {
	page, err := fs.Sub(webFiles, "web")
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/reminders", store.serveReminders)
	mux.Handle("GET /metrics", promhttp.HandlerFor(metrics, promhttp.HandlerOpts{}))
	mux.Handle("GET /", http.FileServerFS(page))
	return mux
}

func (s *Store) serveReminders(w http.ResponseWriter, r *http.Request) {
	params := r.URL.Query()
	filter := query{busiDate: params.Get("busi_date"), entrustNo: params.Get("entrust_no"), limit: 50}
	if filter.busiDate != "" {
		if _, err := time.Parse("20060102", filter.busiDate); err != nil {
			http.Error(w, "busi_date 应为有效的 YYYYMMDD 日期", http.StatusBadRequest)
			return
		}
	}
	if raw := params.Get("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 200 {
			http.Error(w, "limit 应为 1 到 200 之间的整数", http.StatusBadRequest)
			return
		}
		filter.limit = limit
	}
	if raw := params.Get("before_id"); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			http.Error(w, "before_id 应为正整数", http.StatusBadRequest)
			return
		}
		filter.beforeID = id
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	items, err := s.list(ctx, filter)
	if err != nil {
		log.Printf("查询提醒失败: %v", err)
		http.Error(w, "查询提醒失败", http.StatusServiceUnavailable)
		return
	}
	page := struct {
		Items        []Reminder `json:"items"`
		NextBeforeID int64      `json:"next_before_id,omitempty"`
	}{Items: items}
	if len(items) > filter.limit {
		page.Items = items[:filter.limit]
		page.NextBeforeID = page.Items[filter.limit-1].ID
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err := json.NewEncoder(w).Encode(page); err != nil {
		log.Printf("返回提醒查询失败: %v", err)
	}
}
