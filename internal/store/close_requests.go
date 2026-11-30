package store

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"

	"github.com/VivianSobers/swipeline/internal/auth"
)

type CloseRequest struct {
	HighestSeq      int64  `json:"highest_seq"`
	DecisionCount   int64  `json:"decision_count"`
	LifecycleCount  int64  `json:"lifecycle_count"`
	DecisionDigest  string `json:"decision_digest"`
	LifecycleDigest string `json:"lifecycle_digest"`
	ContentDigest   string `json:"content_digest"`
}

var ErrCloseConflict = errors.New("close request conflict or day out of order")

//go:embed batch_writer_lock_key.txt
var batchWriterLockKey string

// RequestClose persists a manifest and seals the day. Identical retries
// return its current state, even after the day has closed.
func (s *Store) RequestClose(ctx context.Context, runID, day string, request CloseRequest) (string, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1::bigint)`, batchWriterLockKey); err != nil {
		return "", err
	}
	var manifest []byte
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT config_json, seal_epoch FROM runs WHERE run_id=$1 FOR UPDATE`, runID).Scan(&manifest, &epoch); err != nil {
		return "", err
	}
	var run auth.Run
	if err = json.Unmarshal(manifest, &run); err != nil {
		return "", err
	}
	state := "OPEN"
	var stored []byte
	err = tx.QueryRowContext(ctx, `SELECT state, request_json FROM close_days WHERE run_id=$1 AND day=$2 FOR UPDATE`, runID, day).Scan(&state, &stored)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if len(stored) > 0 {
		var previous CloseRequest
		if err = json.Unmarshal(stored, &previous); err != nil {
			return "", err
		}
		if previous != request {
			return "", ErrCloseConflict
		}
		if state != "OPEN" {
			if err = captureSealOffsets(ctx, tx); err != nil {
				return "", err
			}
			return state, tx.Commit()
		}
	}
	var earliest bool
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(min(calendar.day)::date=$2::date, false)
		FROM generate_series($3::date, $2::date, interval '1 day') AS calendar(day)
		LEFT JOIN close_days c ON c.run_id=$1 AND c.day=calendar.day::date
		WHERE COALESCE(c.state, 'OPEN')<>'COMPLETE'`, runID, day, run.Day).Scan(&earliest)
	if err != nil {
		return "", err
	}
	if !earliest {
		return "", ErrCloseConflict
	}
	data, err := json.Marshal(request)
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO close_days(run_id, day, request_json, state, sealed_epoch) VALUES($1, $2, $3, 'CLOSING', $4)
		ON CONFLICT(run_id, day) DO UPDATE SET request_json=excluded.request_json, state=excluded.state,
		sealed_epoch=excluded.sealed_epoch, updated_at=clock_timestamp()`, runID, day, data, epoch)
	if err != nil {
		return "", err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE runs SET seal_epoch=seal_epoch+1 WHERE run_id=$1`, runID); err != nil {
		return "", err
	}
	if err = verifyBarrier(ctx, tx, runID, day, epoch, request); err != nil {
		return "", err
	}
	if err = captureSealOffsets(ctx, tx); err != nil {
		return "", err
	}
	return "CLOSING", tx.Commit()
}
