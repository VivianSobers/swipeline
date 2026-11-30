package gateway

import (
	"bytes"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/VivianSobers/swipeline/internal/store"
)

func (s *Service) closeDay(w http.ResponseWriter, r *http.Request) {
	day := r.PathValue("day")
	if _, err := time.Parse("2006-01-02", day); err != nil {
		failure(w, http.StatusBadRequest, "INVALID_DAY")
		return
	}
	request := store.CloseRequest{HighestSeq: -1, DecisionCount: -1, LifecycleCount: -1}
	var raw json.RawMessage
	if body(w, r, &raw) != nil {
		failure(w, http.StatusBadRequest, "INVALID_REQUEST")
		return
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&request) != nil || request.HighestSeq < 0 || request.DecisionCount < 0 || request.LifecycleCount < 0 {
		failure(w, http.StatusBadRequest, "INVALID_REQUEST")
		return
	}
	for _, digest := range []string{request.DecisionDigest, request.LifecycleDigest, request.ContentDigest} {
		if data, err := hex.DecodeString(digest); err != nil || len(data) != 32 {
			failure(w, http.StatusBadRequest, "INVALID_REQUEST")
			return
		}
	}
	state, err := s.DB.RequestClose(r.Context(), r.PathValue("run"), day, request)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		failure(w, http.StatusNotFound, "UNKNOWN_RUN")
	case errors.Is(err, store.ErrCloseConflict):
		failure(w, http.StatusConflict, "CLOSE_CONFLICT")
	case err != nil:
		failure(w, http.StatusServiceUnavailable, "RETRY")
	default:
		reply(w, http.StatusAccepted, map[string]string{"state": state})
	}
}

func (s *Service) dayBarrier(w http.ResponseWriter, r *http.Request) {
	day := r.PathValue("day")
	if _, err := time.Parse("2006-01-02", day); err != nil {
		failure(w, http.StatusBadRequest, "INVALID_DAY")
		return
	}
	status, err := s.DB.CloseBarrierStatus(r.Context(), r.PathValue("run"), day)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		failure(w, http.StatusNotFound, "UNKNOWN_RUN")
	case err != nil:
		failure(w, http.StatusServiceUnavailable, "RETRY")
	default:
		reply(w, http.StatusOK, status)
	}
}
