package trailplanner

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
)

const maxBodyBytes = 1 << 20 // 1 MiB

// tripRequest is the JSON body of POST /tasks.
type tripRequest struct {
	Trail              string `json:"trail"`
	HighestPointMeters int    `json:"highest_point_meters"`
	Days               int    `json:"days"`
	Hikers             int    `json:"hikers"`
	KcalPerDay         int    `json:"kcal_per_day"`
}

type planResponse struct {
	Trail                  string `json:"trail"`
	HighestPointMeters     int    `json:"highest_point_meters"`
	TotalCalories          int    `json:"total_calories"`
	PerHiker               int    `json:"per_hiker"`
	BaseCaloriesPerDay     int    `json:"base_calories_per_day"`
	AdjustedCaloriesPerDay int    `json:"adjusted_calories_per_day"`
	Tip                    string `json:"tip"`
}

type taskResponse struct {
	ID     TaskID        `json:"id"`
	Status TaskState     `json:"status"`
	Result *planResponse `json:"result,omitempty"`
	Error  string        `json:"error,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// API exposes the service and worker pool over HTTP.
type API struct {
	service *Service
	pool    *WorkerPool
	mux     *http.ServeMux
}

func NewAPI(service *Service, pool *WorkerPool) *API {
	a := &API{service: service, pool: pool, mux: http.NewServeMux()}
	a.mux.HandleFunc("POST /tasks", a.createTask)
	a.mux.HandleFunc("GET /tasks/{id}", a.getTask)
	return a
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.mux.ServeHTTP(w, r) }

// createTask validates the trip, stores it and hands it to the worker pool.
// It returns 202 immediately; the work happens in a worker goroutine. The
// request context is not passed to the pool, so a client disconnecting after
// the task was accepted does not cancel the task.
func (a *API) createTask(w http.ResponseWriter, r *http.Request) {
	var req tripRequest
	if status, err := decodeJSON(w, r, &req); err != nil {
		writeError(w, status, err.Error())
		return
	}

	task, err := a.service.Create(Trip(req))
	if err != nil {
		if errors.Is(err, ErrInvalidInput) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		a.internalError(w, err)
		return
	}

	queued, err := a.pool.Submit(task.ID)
	if err != nil {
		// The task was never accepted, so remove it instead of leaving an
		// orphan pending task that nobody can submit through the API.
		if discardErr := a.service.Discard(task.ID); discardErr != nil {
			log.Printf("discard %s: %v", task.ID, discardErr)
		}
		switch {
		case errors.Is(err, ErrQueueFull):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "task queue is full, try again later")
		case errors.Is(err, ErrPoolClosed):
			writeError(w, http.StatusServiceUnavailable, "server is shutting down, not accepting new tasks")
		default:
			a.internalError(w, err)
		}
		return
	}

	w.Header().Set("Location", "/tasks/"+string(queued.ID))
	writeJSON(w, http.StatusAccepted, toResponse(queued))
}

func (a *API) getTask(w http.ResponseWriter, r *http.Request) {
	id := TaskID(r.PathValue("id"))
	task, err := a.service.Get(id)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("task %q not found", id))
			return
		}
		a.internalError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toResponse(task))
}

func (a *API) internalError(w http.ResponseWriter, err error) {
	log.Printf("internal error: %v", err)
	writeError(w, http.StatusInternalServerError, "internal server error")
}

// decodeJSON reads exactly one JSON object with only known fields.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) (int, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var syntaxErr *json.SyntaxError
		var typeErr *json.UnmarshalTypeError
		var maxErr *http.MaxBytesError
		switch {
		case errors.Is(err, io.EOF):
			return http.StatusBadRequest, errors.New("request body must not be empty")
		case errors.As(err, &syntaxErr), errors.Is(err, io.ErrUnexpectedEOF):
			return http.StatusBadRequest, errors.New("malformed JSON")
		case errors.As(err, &typeErr):
			return http.StatusBadRequest, fmt.Errorf("field %q has the wrong type", typeErr.Field)
		case errors.As(err, &maxErr):
			return http.StatusRequestEntityTooLarge, errors.New("request body is too large")
		default:
			// e.g. `json: unknown field "x"`
			return http.StatusBadRequest, err
		}
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return http.StatusBadRequest, errors.New("request body must contain a single JSON object")
	}
	return 0, nil
}

func toResponse(t Task) taskResponse {
	resp := taskResponse{ID: t.ID, Status: t.State, Error: t.Error}
	if t.Result != nil {
		p := planResponse(*t.Result)
		resp.Result = &p
	}
	return resp
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}
