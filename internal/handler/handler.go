package handler

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"sort"
	"time"

	"booking-system/internal/booking"
)

const requestTimeout = 5 * time.Second

type Handler struct {
	store *booking.Store
}

func New(store *booking.Store) *Handler {
	return &Handler{store: store}
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/seats", h.ListSeats)
	mux.HandleFunc("POST /api/book", h.Book)
	mux.HandleFunc("POST /api/cancel", h.Cancel)
	mux.HandleFunc("GET /api/stats", h.Stats)
	mux.HandleFunc("GET /", serveIndex)
	return mux
}

// ─── Handlers ───────────────────────────────────────────────────────────────

func (h *Handler) ListSeats(w http.ResponseWriter, r *http.Request) {
	seats := h.store.ListSeats()

	// sort: row asc, number asc
	sort.Slice(seats, func(i, j int) bool {
		if seats[i].Row != seats[j].Row {
			return seats[i].Row < seats[j].Row
		}
		return seats[i].Number < seats[j].Number
	})

	jsonOK(w, map[string]any{"seats": seats})
}

func (h *Handler) Book(w http.ResponseWriter, r *http.Request) {
	var req booking.BookingRequest
	if !decode(w, r, &req) {
		return
	}
	if req.SeatID == "" || req.CustomerName == "" {
		jsonErr(w, "seat_id and customer_name are required", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	res, err := h.store.Book(ctx, req)
	if err != nil {
		httpStatus := mapErr(err)
		jsonErr(w, err.Error(), httpStatus)
		log.Printf("BOOK ERROR seat=%s customer=%s err=%v", req.SeatID, req.CustomerName, err)
		return
	}

	status := http.StatusOK
	if !res.Success {
		status = http.StatusConflict
	}
	jsonResp(w, res, status)
}

func (h *Handler) Cancel(w http.ResponseWriter, r *http.Request) {
	var req booking.CancelRequest
	if !decode(w, r, &req) {
		return
	}
	if req.SeatID == "" {
		jsonErr(w, "seat_id is required", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	res, err := h.store.Cancel(ctx, req)
	if err != nil {
		jsonErr(w, err.Error(), mapErr(err))
		return
	}

	status := http.StatusOK
	if !res.Success {
		status = http.StatusConflict
	}
	jsonResp(w, res, status)
}

func (h *Handler) Stats(w http.ResponseWriter, r *http.Request) {
	jsonOK(w, h.store.Stats())
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		jsonErr(w, "invalid request body: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func jsonOK(w http.ResponseWriter, v any)              { jsonResp(w, v, http.StatusOK) }
func jsonErr(w http.ResponseWriter, msg string, code int) {
	jsonResp(w, map[string]string{"error": msg}, code)
}
func jsonResp(w http.ResponseWriter, v any, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func mapErr(err error) int {
	switch {
	case errors.Is(err, booking.ErrRateLimited):
		return http.StatusTooManyRequests
	case errors.Is(err, booking.ErrTimeout):
		return http.StatusGatewayTimeout
	case errors.Is(err, booking.ErrSeatNotFound):
		return http.StatusNotFound
	default:
		return http.StatusInternalServerError
	}
}

// serveIndex serves the embedded HTML (reads from static/)
func serveIndex(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "static/index.html")
}
