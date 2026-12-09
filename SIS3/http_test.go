package trailplanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

const validBody = `{"trail":"Pine Pass","highest_point_meters":2000,"days":2,"hikers":3,"kcal_per_day":2500}`

func newTestAPI(t *testing.T, planner Planner, workers, capacity int) (*Service, *WorkerPool, http.Handler) {
	t.Helper()
	s, p := newPool(t, planner, workers, capacity)
	return s, p, NewAPI(s, p)
}

func do(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeTask(t *testing.T, rec *httptest.ResponseRecorder) taskResponse {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	var resp taskResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return resp
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var resp errorResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if resp.Error == "" {
		t.Fatal("error response has empty message")
	}
	return resp.Error
}

// 1, 5: successful creation returns 202 with the id and queued status.
func TestHTTPCreateTaskAccepted(t *testing.T) {
	gate := newGatePlanner()
	s, _, h := newTestAPI(t, gate, 2, 5)
	t.Cleanup(gate.open)

	rec := do(t, h, http.MethodPost, "/tasks", validBody)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body %s", rec.Code, rec.Body)
	}
	resp := decodeTask(t, rec)
	if resp.ID == "" || resp.Status != StateQueued || resp.Result != nil {
		t.Fatalf("unexpected response %+v", resp)
	}
	if loc := rec.Header().Get("Location"); loc != "/tasks/"+string(resp.ID) {
		t.Fatalf("Location = %q", loc)
	}
	stored, err := s.Get(resp.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Input.Trail != "Pine Pass" || stored.Input.Hikers != 3 {
		t.Fatalf("input not stored correctly: %+v", stored.Input)
	}
}

// 2: malformed JSON and invalid input are rejected and no task is created.
func TestHTTPCreateTaskRejectsBadRequests(t *testing.T) {
	cases := []struct {
		name, body string
		status     int
		contains   string
	}{
		{"malformed json", `{"trail": "Pine"`, 400, "malformed JSON"},
		{"syntax error", `{trail: Pine}`, 400, "malformed JSON"},
		{"empty body", ``, 400, "must not be empty"},
		{"wrong type", `{"trail":"Pine","days":"two","hikers":1,"kcal_per_day":2000}`, 400, `"days"`},
		{"unknown field", `{"trail":"Pine","days":1,"hikers":1,"kcal_per_day":2000,"color":"red"}`, 400, "unknown field"},
		{"two objects", validBody + validBody, 400, "single JSON object"},
		{"missing trail", `{"days":1,"hikers":1,"kcal_per_day":2000}`, 400, "trail name is required"},
		{"too many days", `{"trail":"Pine","days":31,"hikers":1,"kcal_per_day":2000}`, 400, "days must be between"},
		{"too high", `{"trail":"Pine","highest_point_meters":9500,"days":1,"hikers":1,"kcal_per_day":2000}`, 400, "highest point"},
		{"too large", `{"trail":"` + strings.Repeat("a", maxBodyBytes) + `"}`, 413, "too large"},
	}
	s, _, h := newTestAPI(t, RationPlanner{}, 2, 5)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := do(t, h, http.MethodPost, "/tasks", tc.body)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tc.status, rec.Body)
			}
			if msg := decodeError(t, rec); !strings.Contains(msg, tc.contains) {
				t.Fatalf("error %q does not mention %q", msg, tc.contains)
			}
		})
	}
	if _, err := s.Get("TR-000001"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a bad request created a task: %v", err)
	}
}

// 3, 4, 5, 6: retrieval of a processed task, a missing task, and wrong method.
func TestHTTPGetTask(t *testing.T) {
	_, p, h := newTestAPI(t, RationPlanner{}, 2, 5)

	created := decodeTask(t, do(t, h, http.MethodPost, "/tasks", validBody))
	p.Shutdown() // wait until workers have processed the task

	rec := do(t, h, http.MethodGet, "/tasks/"+string(created.ID), "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	got := decodeTask(t, rec)
	if got.ID != created.ID || got.Status != StateCompleted || got.Error != "" {
		t.Fatalf("unexpected task %+v", got)
	}
	r := got.Result
	if r == nil || r.TotalCalories != 16500 || r.PerHiker != 5500 || r.AdjustedCaloriesPerDay != 2750 || r.Trail != "Pine Pass" {
		t.Fatalf("unexpected result %+v", r)
	}

	rec = do(t, h, http.MethodGet, "/tasks/TR-999999", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing task: status = %d, want 404", rec.Code)
	}
	if msg := decodeError(t, rec); !strings.Contains(msg, "TR-999999") {
		t.Fatalf("error %q does not name the task", msg)
	}

	if rec := do(t, h, http.MethodDelete, "/tasks/"+string(created.ID), ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE: status = %d, want 405", rec.Code)
	}
}

// 6: the handler returns before processing finishes and the GET endpoint
// shows the task moving through the pool's states.
func TestHTTPCreateIsAsynchronous(t *testing.T) {
	gate := newGatePlanner()
	_, p, h := newTestAPI(t, gate, 2, 5)
	t.Cleanup(gate.open)

	// The planner is blocked, so a synchronous handler would hang here.
	created := decodeTask(t, do(t, h, http.MethodPost, "/tasks", validBody))
	gate.waitStarted(t, 1)

	if got := decodeTask(t, do(t, h, http.MethodGet, "/tasks/"+string(created.ID), "")); got.Status != StateProcessing || got.Result != nil {
		t.Fatalf("while planner is blocked: %+v, want processing without result", got)
	}

	gate.open()
	p.Shutdown()
	if got := decodeTask(t, do(t, h, http.MethodGet, "/tasks/"+string(created.ID), "")); got.Status != StateCompleted || got.Result == nil {
		t.Fatalf("after processing: %+v, want completed with result", got)
	}
}

// A canceled request context (client went away) must not cancel a task
// that was already accepted.
func TestHTTPRequestCancelDoesNotCancelTask(t *testing.T) {
	gate := newGatePlanner()
	s, p, h := newTestAPI(t, gate, 2, 5)
	t.Cleanup(gate.open)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(validBody)).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	created := decodeTask(t, rec)

	gate.waitStarted(t, 1)
	cancel()
	gate.open()
	p.Shutdown()

	mustState(t, s, created.ID, StateCompleted)
}

// 7: many clients at once over a real HTTP server.
func TestHTTPConcurrentRequests(t *testing.T) {
	s, p, h := newTestAPI(t, RationPlanner{}, 4, 100)
	srv := httptest.NewServer(h)
	defer srv.Close()

	const n = 60
	ids := make([]TaskID, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := fmt.Sprintf(`{"trail":"Trail %d","highest_point_meters":2000,"days":%d,"hikers":2,"kcal_per_day":2000}`, i, i%30+1)
			resp, err := http.Post(srv.URL+"/tasks", "application/json", strings.NewReader(body))
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusAccepted {
				errs <- fmt.Errorf("POST %d: status %d", i, resp.StatusCode)
				return
			}
			var tr taskResponse
			if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
				errs <- err
				return
			}
			ids[i] = tr.ID

			// Concurrent reads while workers are writing.
			get, err := http.Get(srv.URL + "/tasks/" + string(tr.ID))
			if err != nil {
				errs <- err
				return
			}
			get.Body.Close()
			if get.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("GET %s: status %d", tr.ID, get.StatusCode)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	p.Shutdown()
	seen := map[TaskID]bool{}
	for i, id := range ids {
		if seen[id] {
			t.Fatalf("duplicate id %s", id)
		}
		seen[id] = true
		got := mustState(t, s, id, StateCompleted)
		if got.Input.Trail != fmt.Sprintf("Trail %d", i) || got.Result.TotalCalories != expectedTotal(i%30+1) {
			t.Fatalf("task %s has wrong data: %+v", id, got)
		}
	}
}

// 8: a full queue gives 503 + Retry-After and leaves no orphan task.
func TestHTTPQueueFull(t *testing.T) {
	gate := newGatePlanner()
	s, p, h := newTestAPI(t, gate, 2, 1)
	t.Cleanup(gate.open)

	var accepted []TaskID
	for i := 0; i < 2; i++ { // occupy both workers
		accepted = append(accepted, decodeTask(t, do(t, h, http.MethodPost, "/tasks", validBody)).ID)
		gate.waitStarted(t, 1)
	}
	accepted = append(accepted, decodeTask(t, do(t, h, http.MethodPost, "/tasks", validBody)).ID) // fills the queue

	rec := do(t, h, http.MethodPost, "/tasks", validBody)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("missing Retry-After header")
	}
	if msg := decodeError(t, rec); !strings.Contains(msg, "queue is full") {
		t.Fatalf("error = %q", msg)
	}
	if _, err := s.Get("TR-000004"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rejected task was kept: %v", err)
	}

	gate.open()
	p.Shutdown()
	for _, id := range accepted {
		mustState(t, s, id, StateCompleted)
	}
}

// 12: once shutdown begins, the API rejects new tasks with 503.
func TestHTTPRejectsAfterShutdown(t *testing.T) {
	s, p, h := newTestAPI(t, RationPlanner{}, 2, 5)
	p.StopAccepting()

	rec := do(t, h, http.MethodPost, "/tasks", validBody)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if msg := decodeError(t, rec); !strings.Contains(msg, "shutting down") {
		t.Fatalf("error = %q", msg)
	}
	if _, err := s.Get("TR-000001"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rejected task was kept: %v", err)
	}
	// Reads still work during shutdown.
	if rec := do(t, h, http.MethodGet, "/tasks/TR-000001", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("GET during shutdown: status = %d", rec.Code)
	}
}
