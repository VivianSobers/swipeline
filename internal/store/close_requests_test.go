package store

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestRequestCloseSealsEpochOnce(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(map[bool]string{false: "absent", true: "open manifest"}[existing], func(t *testing.T) {
			s := database(t)
			r, _ := fixture(t, s)
			ctx := context.Background()
			request := CloseRequest{HighestSeq: 12}
			if _, err := s.DB.Exec(`UPDATE runs SET seal_epoch=7 WHERE run_id=$1`, r.ID); err != nil {
				t.Fatal(err)
			}
			if existing {
				if _, err := s.DB.Exec(`INSERT INTO close_days(run_id, day, request_json) VALUES($1, $2, '{"highest_seq":12}')`, r.ID, r.Day); err != nil {
					t.Fatal(err)
				}
			}
			for range 3 {
				if state, err := s.RequestClose(ctx, r.ID, r.Day, request); err != nil || state != "CLOSING" {
					t.Fatalf("close: state=%q err=%v, want CLOSING", state, err)
				}
				var epoch, sealed int64
				var state string
				err := s.DB.QueryRow(`SELECT r.seal_epoch, c.sealed_epoch, c.state FROM runs r
					JOIN close_days c USING(run_id) WHERE r.run_id=$1 AND c.day=$2`, r.ID, r.Day).Scan(&epoch, &sealed, &state)
				if err != nil || epoch != 8 || sealed != 7 || state != "CLOSING" {
					t.Fatalf("seal: epoch=%d sealed=%d state=%q err=%v, want 8/7/CLOSING", epoch, sealed, state, err)
				}
			}
		})
	}
}

func TestRequestCloseWaitsForBatchWriter(t *testing.T) {
	s := database(t)
	r, _ := fixture(t, s)
	ctx := context.Background()
	writer, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err = writer.ExecContext(ctx, `SELECT pg_advisory_xact_lock(72003)`); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err = s.RequestClose(wait, r.ID, r.Day, CloseRequest{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close while batch writer holds lock: %v, want deadline exceeded", err)
	}
	var epoch int64
	if err = s.DB.QueryRow(`SELECT seal_epoch FROM runs WHERE run_id=$1`, r.ID).Scan(&epoch); err != nil || epoch != 0 {
		t.Fatalf("blocked close changed epoch: %d err=%v", epoch, err)
	}
	var state string
	if err = s.DB.QueryRow(`SELECT state FROM close_days WHERE run_id=$1 AND day=$2`, r.ID, r.Day).Scan(&state); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("blocked close persisted manifest: state=%q err=%v", state, err)
	}
	if err = writer.Rollback(); err != nil {
		t.Fatal(err)
	}
	if state, err = s.RequestClose(ctx, r.ID, r.Day, CloseRequest{}); err != nil || state != "CLOSING" {
		t.Fatalf("close after writer releases lock: state=%q err=%v", state, err)
	}
}
