package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/VivianSobers/swipeline/internal/closeday"
	"github.com/VivianSobers/swipeline/internal/contract"
)

func verifyBarrier(ctx context.Context, tx *sql.Tx, runID, day string, epoch int64, request CloseRequest) error {
	rows, err := tx.QueryContext(ctx, `SELECT 'decision', transaction_id, payload_hash FROM authorizations
		WHERE run_id=$1 AND close_day=$2 AND seal_epoch<=$3
		UNION ALL
		SELECT 'lifecycle', l.event_id, l.payload_hash FROM lifecycle_receipts l
		JOIN authorizations a USING(transaction_id)
		WHERE a.run_id=$1 AND l.close_day=$2 AND l.seal_epoch<=$3`, runID, day, epoch)
	if err != nil {
		return err
	}
	defer rows.Close()
	var decisions, lifecycle []closeday.Entry
	for rows.Next() {
		var entry closeday.Entry
		if err = rows.Scan(&entry.Kind, &entry.ID, &entry.PayloadHash); err != nil {
			return err
		}
		if entry.Kind == "decision" {
			entry.ID = contract.ID(entry.ID, "decision")
			decisions = append(decisions, entry)
		} else {
			lifecycle = append(lifecycle, entry)
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	d, _, err := closeday.Compute(runID, day, decisions)
	if err != nil {
		return err
	}
	l, _, err := closeday.Compute(runID, day, lifecycle)
	if err != nil {
		return err
	}
	_, content, err := closeday.Compute(runID, day, append(decisions, lifecycle...))
	if err != nil {
		return err
	}
	reason := ""
	for _, check := range []struct {
		field     string
		got, want any
	}{
		{"decision_count", int64(d.Count), request.DecisionCount},
		{"lifecycle_count", int64(l.Count), request.LifecycleCount},
		{"decision_digest", d.Sum, request.DecisionDigest},
		{"lifecycle_digest", l.Sum, request.LifecycleDigest},
		{"content_digest", content.Sum, request.ContentDigest},
	} {
		if !strings.EqualFold(fmt.Sprint(check.got), fmt.Sprint(check.want)) {
			reason = fmt.Sprintf("%s mismatch: expected %v, got %v", check.field, check.want, check.got)
			break
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE close_days SET blocked_reason=$3, updated_at=clock_timestamp()
		WHERE run_id=$1 AND day=$2`, runID, day, reason)
	return err
}

type CloseBarrierStatus struct {
	State         string `json:"state"`
	BlockedReason string `json:"blocked_reason"`
}

func (s *Store) CloseBarrierStatus(ctx context.Context, runID, day string) (CloseBarrierStatus, error) {
	var status CloseBarrierStatus
	err := s.DB.QueryRowContext(ctx, `SELECT COALESCE(c.state, 'OPEN'), COALESCE(c.blocked_reason, '')
		FROM runs r LEFT JOIN close_days c ON c.run_id=r.run_id AND c.day=$2
		WHERE r.run_id=$1`, runID, day).Scan(&status.State, &status.BlockedReason)
	return status, err
}
