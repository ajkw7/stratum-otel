package api

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/stratum-otel/collector/internal/ingest"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/query"
	"github.com/stratum-otel/collector/internal/storage"
)

func parseProfileFilter(q url.Values) storage.ProfileFilter {
	text := strings.TrimSpace(q.Get("q"))
	if text == "" {
		text = strings.TrimSpace(q.Get("filter"))
	}
	return storage.ProfileFilter{
		Service:     strings.TrimSpace(q.Get("service")),
		ProfileType: strings.TrimSpace(q.Get("profile_type")),
		Unit:        strings.TrimSpace(q.Get("unit")),
		TraceID:     strings.TrimSpace(q.Get("trace_id")),
		Text:        text,
		StartNs:     parseInt64(q.Get("start_ns")),
		EndNs:       parseInt64(q.Get("end_ns")),
	}
}

func (s *Server) handleIngestPprof(w http.ResponseWriter, r *http.Request) {
	ingest.HandleProfileUpload(w, r, s.nodeID, s.memory, func(_ context.Context, samples []model.ProfileSample) {
		s.wal.LogProfiles(samples)
		s.store.AppendProfiles(samples)
	})
}

func (s *Server) handleProfileTypes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	localOnly := strings.EqualFold(q.Get("local_only"), "true")
	types, err := s.fedQuery.ListProfileTypes(r.Context(), parseProfileFilter(q), q, localOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if types == nil {
		types = []query.ProfileTypeMeta{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"profile_types": types})
}

func (s *Server) handleProfileFlamegraph(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	filter := parseProfileFilter(q)
	maxDepth := int(parseInt64(q.Get("max_depth")))
	localOnly := strings.EqualFold(q.Get("local_only"), "true")

	res, err := s.fedQuery.QueryFlamegraph(r.Context(), filter, maxDepth, q, localOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleExportProfilesArrow(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	filter := parseProfileFilter(r.URL.Query())
	w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
	w.Header().Set("Content-Disposition", `attachment; filename="profiles.arrow"`)
	if err := s.store.ExportProfilesArrow(w, filter); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}
