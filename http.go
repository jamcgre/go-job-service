package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
)

type errorResponse struct {
	Error string `json:"error"`
}

type healthResponse struct {
	Status string `json:"status"`
}

type statsResponse struct {
	RetriedJobs int `json:"retriedJobs"`
}

func NewMux(svc *Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		handleHealth(w, svc)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, statsResponse{RetriedJobs: svc.RetriedJobs()})
	})
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		handleSubmit(w, r, svc)
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		handleGet(w, r, svc)
	})
	return mux
}

func handleHealth(w http.ResponseWriter, svc *Service) {
	if !svc.Healthy() {
		writeJSON(w, http.StatusServiceUnavailable, healthResponse{Status: "down"})
		return
	}
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok"})
}

func handleSubmit(w http.ResponseWriter, r *http.Request, svc *Service) {
	var req struct {
		Task            string `json:"task"`
		FailForAttempts int    `json:"failForAttempts"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || dec.More() {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "request body must be JSON with task and optional failForAttempts"})
		return
	}
	job, err := svc.Submit(req.Task, req.FailForAttempts)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, job)
}

func handleGet(w http.ResponseWriter, r *http.Request, svc *Service) {
	job, err := svc.Get(r.PathValue("id"))
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrEmptyTask), errors.Is(err, ErrTaskTooLong), errors.Is(err, ErrBadFailFor):
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
	case errors.Is(err, ErrNotFound):
		writeJSON(w, http.StatusNotFound, errorResponse{Error: err.Error()})
	case errors.Is(err, ErrStopped):
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: err.Error()})
	default:
		log.Printf("request failed: %v", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal error"})
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Printf("write json: %v", err)
	}
}
