package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestCloseDayState(t *testing.T) {
	s := database(t)
	r, _ := fixture(t, s)
	ctx := context.Background()
	if got, err := s.CloseDayState(ctx, r.ID, r.Day); err != nil || got != "OPEN" {
		t.Fatalf("absent day: state=%q err=%v", got, err)
	}
	if _, err := s.DB.Exec(`INSERT INTO close_days(run_id, day, state) VALUES($1, $2, 'OPEN')`, r.ID, r.Day); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"OPEN", "CLOSING", "FROZEN", "COMPLETE"} {
		if _, err := s.DB.Exec(`UPDATE close_days SET state=$3 WHERE run_id=$1 AND day=$2`, r.ID, r.Day, state); err != nil {
			t.Fatal(err)
		}
		if got, err := s.CloseDayState(ctx, r.ID, r.Day); err != nil || got != state {
			t.Fatalf("stored %s: state=%q err=%v", state, got, err)
		}
	}
	other, _ := fixture(t, s)
	for _, key := range [][2]string{{other.ID, r.Day}, {r.ID, "2026-10-09"}} {
		if got, err := s.CloseDayState(ctx, key[0], key[1]); err != nil || got != "OPEN" {
			t.Fatalf("unrelated day %v: state=%q err=%v", key, got, err)
		}
	}
	if _, err := s.CloseDayState(ctx, r.ID, "invalid-date"); err == nil {
		t.Fatal("database error hidden as OPEN")
	}
}

func TestCloseDaysSchema(t *testing.T) {
	s := database(t)
	r, _ := fixture(t, s)
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal("repeat migration:", err)
	}
	var updated time.Time
	err := s.DB.QueryRow(`INSERT INTO close_days(
		run_id, day, state, sealed_epoch, request_json, seal_offsets, canonical_offsets,
		posting_instant, posting_count, posting_digest, positions_instant, positions_checksum)
		VALUES($1, $2, 'CLOSING', 1, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,
		'20261009000000', 0, 'digest', '20261009000001', 'checksum') RETURNING updated_at`, r.ID, r.Day).Scan(&updated)
	if err != nil || updated.IsZero() {
		t.Fatalf("close manifest: updated_at=%v err=%v", updated, err)
	}
	for _, tc := range []struct {
		name, query, code string
	}{
		{"duplicate day", `INSERT INTO close_days(run_id, day, state) VALUES($1, $2, 'OPEN')`, "23505"},
		{"invalid state", `UPDATE close_days SET state='INVALID' WHERE run_id=$1 AND day=$2`, "23514"},
		{"null state", `UPDATE close_days SET state=NULL WHERE run_id=$1 AND day=$2`, "23502"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.DB.Exec(tc.query, r.ID, r.Day)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != tc.code {
				t.Fatalf("expected %s, got %v", tc.code, err)
			}
		})
	}
}
