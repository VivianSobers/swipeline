package store

import (
	"context"
	"database/sql"
)

func captureSealOffsets(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `WITH matching AS (
		SELECT c.run_id, c.day, o.topic, o.partition, o.sent_at, o.broker_offset
		FROM close_days c JOIN outbox o ON o.payload->>'run_id'=c.run_id
		 AND o.payload->>'close_day'=c.day::text
		 AND (o.payload->>'seal_epoch')::bigint<=c.sealed_epoch
		WHERE c.state='CLOSING' AND c.seal_offsets IS NULL AND c.blocked_reason=''
	), partition_ends AS (
		SELECT run_id, day, topic, partition, max(broker_offset)+1 AS end_offset
		FROM matching GROUP BY run_id, day, topic, partition
	), topic_ends AS (
		SELECT run_id, day, topic, jsonb_object_agg(partition::text, end_offset) AS partitions
		FROM partition_ends GROUP BY run_id, day, topic
	)
	UPDATE close_days c SET seal_offsets=COALESCE(
		(SELECT jsonb_object_agg(topic, partitions) FROM topic_ends t
		 WHERE t.run_id=c.run_id AND t.day=c.day), '{}'::jsonb), updated_at=clock_timestamp()
	WHERE c.state='CLOSING' AND c.seal_offsets IS NULL AND c.blocked_reason=''
	 AND NOT EXISTS (SELECT 1 FROM authorizations a WHERE a.run_id=c.run_id
		AND a.close_day=c.day AND a.seal_epoch<=c.sealed_epoch AND a.status='PENDING')
	 AND NOT EXISTS (SELECT 1 FROM matching m WHERE m.run_id=c.run_id AND m.day=c.day
		AND (m.sent_at IS NULL OR m.broker_offset IS NULL))`)
	return err
}

// CaptureSealOffsets completes drained seals, including after a relay restart.
func (s *Store) CaptureSealOffsets(ctx context.Context) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1::bigint)`, batchWriterLockKey); err != nil {
		return err
	}
	if err = captureSealOffsets(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}
