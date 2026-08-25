package transport

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"telemetry/internal/model"
	"telemetry/internal/pipeline"
)

type Server struct{ service *pipeline.Service }

func New(service *pipeline.Service) *Server { return &Server{service: service} }

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("POST /streams/{stream}/frames", s.ingest)
	return recoverRequests(mux)
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SensorID string            `json:"sensor_id"`
		Sequence uint64            `json:"sequence"`
		Payload  string            `json:"payload"`
		Labels   map[string]string `json:"labels"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid frame", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(body.SensorID) == "" {
		http.Error(w, "sensor_id is required", http.StatusBadRequest)
		return
	}
	s.service.Store.AppendFrame(r.PathValue("stream"), model.Frame{SensorID: body.SensorID, Sequence: body.Sequence, Payload: []byte(body.Payload), Labels: body.Labels, At: time.Now().UTC()})
	w.WriteHeader(http.StatusAccepted)
}

func recoverRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recover() != nil {
				// A panic may have occurred after the handler already produced
				// side effects (e.g. an appended frame). Replaying the request
				// would duplicate those side effects, so we only surface the
				// failure and never re-enter the handler.
				http.Error(w, "processing failure", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}
