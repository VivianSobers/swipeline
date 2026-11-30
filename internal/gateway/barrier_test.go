package gateway

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestCloseBarrierHTTP(t *testing.T) {
	s, run, _ := service(t)
	run.ID = "u58-barrier-pending"
	if w := invoke(s, http.MethodPost, "/v1/runs", run, ""); w.Code != http.StatusCreated {
		t.Fatal(w.Code, w.Body.String())
	}
	t.Cleanup(func() {
		for _, query := range []string{
			`DELETE FROM lifecycle_receipts WHERE transaction_id IN (SELECT transaction_id FROM authorizations WHERE run_id=$1)`,
			`DELETE FROM authorizations WHERE run_id=$1`,
			`DELETE FROM close_days WHERE run_id=$1`,
			`DELETE FROM runs WHERE run_id=$1`,
		} {
			if _, err := s.DB.DB.Exec(query, run.ID); err != nil {
				t.Error(err)
			}
		}
	})
	for _, query := range []string{
		`INSERT INTO authorizations(transaction_id, run_id, payload_hash, request_json, received_at,
		 scoring_deadline_at, response_deadline_at, deadline_mode, seal_epoch, close_day, accepted_card_seq, status, final_json)
		 VALUES('u58-admitted', $1, repeat('a',64), '{}', 0, 0, 0, 'latency', 1, '2026-10-08', 1, 'PENDING', NULL)`,
		`INSERT INTO lifecycle_receipts(event_id, transaction_id, payload_hash, payload_json, seal_epoch, close_day)
		 SELECT 'u58-life', transaction_id, repeat('b',64), '{}', 7, '2026-10-08' FROM authorizations WHERE run_id=$1`,
	} {
		if _, err := s.DB.DB.Exec(query, run.ID); err != nil {
			t.Fatal(err)
		}
	}
	path := "/v1/runs/" + run.ID + "/days/" + run.Day
	for _, tc := range []struct{ name, field string }{
		{"match", ""},
		{"decision count mismatch", "decision_count"},
		{"lifecycle count mismatch", "lifecycle_count"},
		{"decision id mismatch", "decision_digest"},
		{"lifecycle id mismatch", "lifecycle_digest"},
		{"content mismatch", "content_digest"},
		{"other day and epoch excluded", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := s.DB.DB.Exec(`DELETE FROM close_days WHERE run_id=$1`, run.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := s.DB.DB.Exec(`UPDATE runs SET seal_epoch=7 WHERE run_id=$1`, run.ID); err != nil {
				t.Fatal(err)
			}
			if tc.name == "other day and epoch excluded" {
				for _, query := range []string{
					`INSERT INTO authorizations SELECT 'u58-pending-future', run_id, payload_hash, request_json, received_at,
					 scoring_deadline_at, response_deadline_at, deadline_mode, 1, '2026-10-09', 2, status, final_json
					 FROM authorizations WHERE transaction_id='u58-admitted' AND run_id=$1`,
					`INSERT INTO lifecycle_receipts(event_id, transaction_id, payload_hash, payload_json, seal_epoch, close_day)
					 SELECT 'u58-pending-future-life', transaction_id, payload_hash, payload_json, 1, '2026-10-09'
					 FROM lifecycle_receipts WHERE event_id='u58-life' AND transaction_id IN (SELECT transaction_id FROM authorizations WHERE run_id=$1)`,
					`INSERT INTO authorizations SELECT 'u58-pending-later', run_id, payload_hash, request_json, received_at,
					 scoring_deadline_at, response_deadline_at, deadline_mode, 8, close_day, 3, status, final_json
					 FROM authorizations WHERE transaction_id='u58-admitted' AND run_id=$1`,
					`INSERT INTO lifecycle_receipts(event_id, transaction_id, payload_hash, payload_json, seal_epoch, close_day)
					 SELECT 'u58-pending-later-life', transaction_id, payload_hash, payload_json, 8, close_day
					 FROM lifecycle_receipts WHERE event_id='u58-life' AND transaction_id IN (SELECT transaction_id FROM authorizations WHERE run_id=$1)`,
				} {
					if _, err := s.DB.DB.Exec(query, run.ID); err != nil {
						t.Fatal(err)
					}
				}
			}
			request := map[string]any{
				"highest_seq": 1, "decision_count": 1, "lifecycle_count": 1,
				"decision_digest":  "8aba18e5f8299cdcdc371ceec311fec8f14261d3a0ccd88dc610fe15c3a0121f",
				"lifecycle_digest": "ac381b03ffcb62e4ecdf639d7d3b7ec05521cd74a1e0a0eac8b8c89f287495f3",
				"content_digest":   "8ab8f528ba23039594b5ec9c07df4866d8b0402f469e455556cdf8c513136dcc",
			}
			if strings.HasSuffix(tc.field, "count") {
				request[tc.field] = 2
			} else if tc.field != "" {
				request[tc.field] = strings.Repeat("0", 64)
			}
			for range 2 {
				if w := invoke(s, http.MethodPost, path+"/close", request, ""); w.Code != http.StatusAccepted {
					t.Fatal(w.Code, w.Body.String())
				}
			}
			w := invoke(&Service{DB: s.DB}, http.MethodGet, path, nil, "")
			var got struct {
				State         string  `json:"state"`
				BlockedReason *string `json:"blocked_reason"`
			}
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.State != "CLOSING" || got.BlockedReason == nil {
				t.Fatalf("barrier status: %d %s", w.Code, w.Body.String())
			}
			if tc.field == "" && *got.BlockedReason != "" || tc.field != "" && !strings.Contains(*got.BlockedReason, tc.field) {
				t.Fatalf("blocked reason: %q, want mismatch field %q", *got.BlockedReason, tc.field)
			}
			var stored string
			if err := s.DB.DB.QueryRow(`SELECT blocked_reason FROM close_days WHERE run_id=$1 AND day=$2`, run.ID, run.Day).Scan(&stored); err != nil || stored != *got.BlockedReason {
				t.Fatalf("persisted reason: %q err=%v", stored, err)
			}
		})
	}
}
