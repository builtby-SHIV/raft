package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"raft/proto"
	"raft/raft"
)

const commandTimeout = 10 * time.Second

type Response struct {
	Message string
}

type AddRequest struct {
	Key string
	Val string
}

type NonAddRequest struct {
	Key string
}

type Server struct {
	ns *raft.NodeState
}

func NewServer(ns *raft.NodeState) *Server {
	return &Server{ns: ns}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /put", s.add)
	mux.HandleFunc("GET /get", s.get)
	mux.HandleFunc("DELETE /del", s.delete)
	mux.HandleFunc("GET /state", s.state)
	mux.HandleFunc("GET /events", s.events)
	return mux
}

func (s *Server) add(w http.ResponseWriter, r *http.Request) {
	var req AddRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.Key) == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}
	if s.ns == nil {
		http.Error(w, "node is not initialized", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()

	err := s.ns.Apply(ctx, &raft.ClientCmd{Command: proto.Command_PUT, Key: req.Key, Value: req.Val})
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, raft.ErrNotLeader) {
			status = http.StatusServiceUnavailable
		}
		http.Error(w, err.Error(), status)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(Response{Message: "Key-Val pair created"})
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	var req NonAddRequest
	if key := r.URL.Query().Get("key"); key != "" {
		req.Key = key
	} else if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	if req.Key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}
	if s.ns == nil {
		http.Error(w, "node is not initialized", http.StatusServiceUnavailable)
		return
	}

	value, ok := s.ns.Get(req.Key)
	w.Header().Set("Content-Type", "application/json")
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{"key": req.Key, "error": "key not found"})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]string{"key": req.Key, "value": value})
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	var req NonAddRequest
	if key := r.URL.Query().Get("key"); key != "" {
		req.Key = key
	} else if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	if req.Key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}
	if s.ns == nil {
		http.Error(w, "node is not initialized", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()

	err := s.ns.Apply(ctx, &raft.ClientCmd{Command: proto.Command_DELETE, Key: req.Key})
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, raft.ErrNotLeader) {
			status = http.StatusServiceUnavailable
		}
		http.Error(w, err.Error(), status)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"msg": "Key successfully deleted"})
}

func (s *Server) state(w http.ResponseWriter, r *http.Request) {
	if s.ns == nil {
		http.Error(w, "node is not initialized", http.StatusServiceUnavailable)
		return
	}
	limit := 250
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			limit = parsed
		}
	}
	if limit < 0 {
		limit = 0
	}
	if limit > 5000 {
		limit = 5000
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(s.ns.SnapshotState(limit))
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	if s.ns == nil {
		http.Error(w, "node is not initialized", http.StatusServiceUnavailable)
		return
	}
	var since uint64
	if raw := r.URL.Query().Get("since"); raw != "" {
		if parsed, err := strconv.ParseUint(raw, 10, 64); err == nil {
			since = parsed
		}
	}
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"events": s.ns.RecentEvents(since, limit),
	})
}
