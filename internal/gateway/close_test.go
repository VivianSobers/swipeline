package gateway

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func closeBody() map[string]any {
	return map[string]any{
		"highest_seq": 12, "decision_count": 10, "lifecycle_count": 2,
		"decision_digest":  strings.Repeat("a", 64),
		"lifecycle_digest": strings.Repeat("b", 64),
		"content_digest":   strings.Repeat("c", 64),
	}
}

func TestCloseRequestHTTP(t *testing.T) {
	s, run, _ := service(t)
	if w := invoke(s, http.MethodPost, "/v1/runs", run, ""); w.Code != http.StatusCreated {
		t.Fatal(w.Code, w.Body.String())
	}
	path := "/v1/runs/" + run.ID + "/days/" + run.Day + "/close"
	request := closeBody()
	post := func(s *Service, path, state string, request any, code int) {
		t.Helper()
		w := invoke(s, http.MethodPost, path, request, "")
		if w.Code != code {
			t.Fatalf("%s: got %d %s, want %d", path, w.Code, w.Body.String(), code)
		}
		if state != "" {
			var got struct {
				State string `json:"state"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.State != state {
				t.Fatalf("state: %s, want %s", w.Body.String(), state)
			}
		}
	}
	post(s, path, "CLOSING", request, http.StatusAccepted)
	var stored map[string]any
	var raw []byte
	if err := s.DB.DB.QueryRow(`SELECT request_json FROM close_days WHERE run_id=$1 AND day=$2`, run.ID, run.Day).Scan(&raw); err != nil {
		t.Fatal("request not persisted:", err)
	}
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatal(err)
	}
	for key, want := range request {
		if fmt.Sprint(stored[key]) != fmt.Sprint(want) {
			t.Fatalf("stored %s=%v, want %v", key, stored[key], want)
		}
	}
	post(&Service{DB: s.DB}, path, "CLOSING", raw, http.StatusAccepted)
	for _, key := range []string{"highest_seq", "decision_count", "lifecycle_count", "decision_digest", "lifecycle_digest", "content_digest"} {
		changed := closeBody()
		if strings.HasSuffix(key, "digest") {
			changed[key] = strings.Repeat("d", 64)
		} else {
			changed[key] = 13
		}
		post(s, path, "", changed, http.StatusConflict)
	}
	for _, state := range []string{"CLOSING", "FROZEN", "COMPLETE"} {
		if _, err := s.DB.DB.Exec(`UPDATE close_days SET state=$3 WHERE run_id=$1 AND day=$2`, run.ID, run.Day, state); err != nil {
			t.Fatal(err)
		}
		post(s, path, state, request, http.StatusAccepted)
	}
	var epoch, sealed int64
	err := s.DB.DB.QueryRow(`SELECT r.seal_epoch, c.sealed_epoch FROM runs r
		JOIN close_days c USING(run_id) WHERE r.run_id=$1 AND c.day=$2`, run.ID, run.Day).Scan(&epoch, &sealed)
	if err != nil || epoch != 1 || sealed != 0 {
		t.Fatalf("retries changed seal: epoch=%d sealed=%d err=%v", epoch, sealed, err)
	}
}

func TestCloseRequestDayOrderHTTP(t *testing.T) {
	s, run, _ := service(t)
	if w := invoke(s, http.MethodPost, "/v1/runs", run, ""); w.Code != http.StatusCreated {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, tc := range []struct {
		day  string
		code int
	}{
		{"2026-10-07", http.StatusConflict},
		{"2026-10-09", http.StatusConflict},
		{"2026-10-10", http.StatusConflict},
		{run.Day, http.StatusAccepted},
		{"2026-10-09", http.StatusConflict},
	} {
		w := invoke(s, http.MethodPost, "/v1/runs/"+run.ID+"/days/"+tc.day+"/close", closeBody(), "")
		if w.Code != tc.code {
			t.Fatalf("day %s: got %d %s, want %d", tc.day, w.Code, w.Body.String(), tc.code)
		}
	}
	if _, err := s.DB.DB.Exec(`UPDATE close_days SET state='COMPLETE' WHERE run_id=$1`, run.ID); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		day  string
		code int
	}{
		{"2026-10-10", http.StatusConflict},
		{"2026-10-09", http.StatusAccepted},
	} {
		w := invoke(s, http.MethodPost, "/v1/runs/"+run.ID+"/days/"+tc.day+"/close", closeBody(), "")
		if w.Code != tc.code {
			t.Fatalf("day %s after completion: %d %s", tc.day, w.Code, w.Body.String())
		}
	}
	var count int
	if err := s.DB.DB.QueryRow(`SELECT count(*) FROM close_days WHERE run_id=$1`, run.ID).Scan(&count); err != nil || count != 2 {
		t.Fatalf("rejected requests persisted: count=%d err=%v", count, err)
	}
}

func TestCloseRequestValidationHTTP(t *testing.T) {
	s, run, _ := service(t)
	path := "/v1/runs/" + run.ID + "/days/" + run.Day + "/close"
	if w := invoke(s, http.MethodPost, path, closeBody(), ""); w.Code != http.StatusNotFound {
		t.Fatal("unknown run:", w.Code, w.Body.String())
	}
	if w := invoke(s, http.MethodPost, "/v1/runs", run, ""); w.Code != http.StatusCreated {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, payload := range []any{[]byte("{"), []byte("null"), []byte("{}"), []byte("{} {}"), []byte(strings.Repeat(" ", 16385) + "{}")} {
		if w := invoke(s, http.MethodPost, path, payload, ""); w.Code != http.StatusBadRequest {
			t.Fatalf("invalid body: %d %s", w.Code, w.Body.String())
		}
	}
	for _, key := range []string{"highest_seq", "decision_count", "lifecycle_count", "decision_digest", "lifecycle_digest", "content_digest"} {
		for _, value := range []any{nil, -1, "invalid"} {
			bad := closeBody()
			bad[key] = value
			if w := invoke(s, http.MethodPost, path, bad, ""); w.Code != http.StatusBadRequest {
				t.Fatalf("invalid %s=%v: %d %s", key, value, w.Code, w.Body.String())
			}
		}
		missing := closeBody()
		delete(missing, key)
		if w := invoke(s, http.MethodPost, path, missing, ""); w.Code != http.StatusBadRequest {
			t.Fatalf("missing %s: %d %s", key, w.Code, w.Body.String())
		}
	}
	if w := invoke(s, http.MethodPost, "/v1/runs/"+run.ID+"/days/2026-02-30/close", closeBody(), ""); w.Code != http.StatusBadRequest {
		t.Fatal("invalid day:", w.Code, w.Body.String())
	}
	empty := closeBody()
	for key := range empty {
		if strings.HasSuffix(key, "digest") {
			empty[key] = strings.Repeat("0", 64)
		} else {
			empty[key] = 0
		}
	}
	if w := invoke(s, http.MethodPost, path, empty, ""); w.Code != http.StatusAccepted {
		t.Fatal("empty day:", w.Code, w.Body.String())
	}
	if err := s.DB.DB.Close(); err != nil {
		t.Fatal(err)
	}
	if w := invoke(s, http.MethodPost, path, empty, ""); w.Code != http.StatusServiceUnavailable {
		t.Fatal("unavailable storage:", w.Code, w.Body.String())
	}
}
