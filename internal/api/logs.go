package api

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/stratum-otel/collector/internal/storage"
)

// severities maps the names of OTLP severity ranges to their lowest number.
var severities = map[string]int32{"TRACE": 1, "DEBUG": 5, "INFO": 9, "WARN": 13, "ERROR": 17, "FATAL": 21}

func parseLogFilter(q url.Values) (storage.LogFilter, error) {
	filter := storage.LogFilter{
		TraceID: strings.TrimSpace(q.Get("trace_id")),
		Service: strings.TrimSpace(q.Get("service")),
		Text:    strings.TrimSpace(q.Get("q")),
		StartNs: parseInt64(q.Get("start_ns")),
		EndNs:   parseInt64(q.Get("end_ns")),
	}
	if raw := strings.TrimSpace(q.Get("min_severity")); raw != "" {
		var ok bool
		if filter.MinSeverity, ok = severities[strings.ToUpper(raw)]; !ok {
			n, err := strconv.ParseInt(raw, 10, 32)
			if err != nil {
				return filter, fmt.Errorf("min_severity %q: want TRACE, DEBUG, INFO, WARN, ERROR, FATAL or a number", raw)
			}
			filter.MinSeverity = int32(n)
		}
	}
	return filter, nil
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	filter, err := parseLogFilter(q)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	localOnly := strings.EqualFold(q.Get("local_only"), "true")
	res, err := s.fedQuery.QueryLogs(r.Context(), filter, int(parseInt64(q.Get("limit"))), q, localOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleExportLogsArrow(w http.ResponseWriter, r *http.Request) {
	filter, err := parseLogFilter(r.URL.Query())
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
	w.Header().Set("Content-Disposition", `attachment; filename="logs.arrow"`)
	if err := s.store.ExportLogsArrow(w, filter); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}
