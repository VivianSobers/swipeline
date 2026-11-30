package gateway

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"
)

func TestCloseDayStatusHTTP(t *testing.T) {
	s, run, _ := service(t)
	if w := invoke(s, http.MethodPost, "/v1/runs", run, ""); w.Code != http.StatusCreated {
		t.Fatal(w.Code, w.Body.String())
	}
	path := "/v1/runs/" + run.ID + "/days/" + run.Day
	check := func(t *testing.T, want string) {
		t.Helper()
		w := invoke(&Service{DB: s.DB}, http.MethodGet, path, nil, "")
		var got, expected map[string]any
		if err := json.Unmarshal([]byte(want), &expected); err != nil {
			t.Fatal(err)
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil || !reflect.DeepEqual(got, expected) {
			t.Fatalf("day status: %d %s, want %s", w.Code, w.Body.String(), want)
		}
	}
	check(t, `{"state":"OPEN","sealed_epoch":null,"blocked_reason":"","seal_offsets":null,
		"canonical_offsets":null,"decision_count":null,"lifecycle_count":null,"posting_count":null}`)
	if _, err := s.DB.DB.Exec(`INSERT INTO close_days(run_id, day, state, sealed_epoch, request_json, blocked_reason)
		VALUES($1, $2, 'CLOSING', 0, '{"decision_count":0,"lifecycle_count":0}', 'outbox pending')`, run.ID, run.Day); err != nil {
		t.Fatal(err)
	}
	check(t, `{"state":"CLOSING","sealed_epoch":0,"blocked_reason":"outbox pending","seal_offsets":null,
		"canonical_offsets":null,"decision_count":0,"lifecycle_count":0,"posting_count":null}`)
	for _, state := range []string{"CLOSING", "FROZEN", "COMPLETE"} {
		t.Run(state, func(t *testing.T) {
			if _, err := s.DB.DB.Exec(`UPDATE close_days SET state=$3, sealed_epoch=7, blocked_reason='',
				request_json='{"decision_count":12,"lifecycle_count":4}',
				seal_offsets='{"raw.finals":{"0":21,"2":9},"raw.lifecycle":{"1":6}}',
				canonical_offsets='{"decisions":{"0":19},"lifecycle":{"1":6}}', posting_count=3
				WHERE run_id=$1 AND day=$2`, run.ID, run.Day, state); err != nil {
				t.Fatal(err)
			}
			check(t, fmt.Sprintf(`{"state":%q,"sealed_epoch":7,"blocked_reason":"",
				"seal_offsets":{"raw.finals":{"0":21,"2":9},"raw.lifecycle":{"1":6}},
				"canonical_offsets":{"decisions":{"0":19},"lifecycle":{"1":6}},
				"decision_count":12,"lifecycle_count":4,"posting_count":3}`, state))
		})
	}
	path = "/v1/runs/" + run.ID + "/days/2026-10-09"
	check(t, `{"state":"OPEN","sealed_epoch":null,"blocked_reason":"","seal_offsets":null,
		"canonical_offsets":null,"decision_count":null,"lifecycle_count":null,"posting_count":null}`)
}

func TestCloseDayStatusErrorsHTTP(t *testing.T) {
	s, run, _ := service(t)
	path := "/v1/runs/" + run.ID + "/days/"
	for _, tc := range []struct {
		day, want string
		code      int
	}{
		{"2026-02-30", "INVALID_DAY", http.StatusBadRequest},
		{run.Day, "UNKNOWN_RUN", http.StatusNotFound},
	} {
		w := invoke(s, http.MethodGet, path+tc.day, nil, "")
		var got map[string]string
		if w.Code != tc.code || json.Unmarshal(w.Body.Bytes(), &got) != nil || got["error"] != tc.want {
			t.Fatalf("day %s: %d %s, want %d %s", tc.day, w.Code, w.Body.String(), tc.code, tc.want)
		}
	}
	if err := s.DB.DB.Close(); err != nil {
		t.Fatal(err)
	}
	w := invoke(s, http.MethodGet, path+run.Day, nil, "")
	var got map[string]string
	if w.Code != http.StatusServiceUnavailable || json.Unmarshal(w.Body.Bytes(), &got) != nil || got["error"] != "RETRY" {
		t.Fatal(w.Code, w.Body.String())
	}
}
