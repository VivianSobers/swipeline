package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/VivianSobers/swipeline/internal/auth"
	"github.com/VivianSobers/swipeline/internal/contract"
	"github.com/VivianSobers/swipeline/internal/lifecycle"
)

func TestLifecycleCloseDay(t *testing.T) {
	for _, c := range []struct {
		state, successor, want string
	}{
		{"CLOSING", "", "2026-10-09"},
		{"FROZEN", "OPEN", "2026-10-09"},
		{"COMPLETE", "", "2026-10-09"},
		{"COMPLETE", "FROZEN", "2026-10-10"},
	} {
		t.Run(c.state+"/"+c.successor, func(t *testing.T) {
			s := database(t)
			r, e := fixture(t, s)
			ctx := context.Background()
			now := time.Now().UnixMilli()
			rows, err := s.Admit(ctx, []Input{{Event: e, Received: now}})
			if err != nil {
				t.Fatal(err)
			}
			req := rows[0].Request
			if _, err = s.Finalize(ctx, []Choice{{ID: e.TransactionID, Proposal: &auth.Proposal{Request: req, ProposalID: contract.ID(e.TransactionID, "prop"), Decision: "APPROVE", Reason: "OK", Flags: []string{}, Score: 10}}}); err != nil {
				t.Fatal(err)
			}
			clear, err := lifecycle.New(e.RunID, e.TransactionID, e.SourceSeq, 2, "CLEAR", e.EventID, now+1000, now, e.AuthorizationDate, e.Currency, e.AmountMinor, e.MerchantID, e.IssuerBankID, e.AcquirerBankID, e.ReferenceVersion, req.Epoch, req.CloseDay)
			if err != nil {
				t.Fatal(err)
			}
			before, err := s.ReceiveLifecycle(ctx, clear)
			if err != nil || before.CloseDay != "2026-10-08" || before.SealEpoch != 0 {
				t.Fatalf("before seal: %+v err=%v", before, err)
			}
			if _, err = s.RequestClose(ctx, r.ID, r.Day, CloseRequest{}); err != nil {
				t.Fatal(err)
			}
			if _, err = s.DB.Exec(`UPDATE close_days SET state=$3 WHERE run_id=$1 AND day=$2`, r.ID, r.Day, c.state); err != nil {
				t.Fatal(err)
			}
			if c.successor != "" {
				if _, err = s.DB.Exec(`INSERT INTO close_days(run_id, day, state) VALUES($1, '2026-10-09', $2)`, r.ID, c.successor); err != nil {
					t.Fatal(err)
				}
			}
			retry, err := s.ReceiveLifecycle(ctx, clear)
			if err != nil || retry != before {
				t.Fatalf("pre-seal retry: %+v err=%v want %+v", retry, err, before)
			}
			late, err := lifecycle.New(e.RunID, e.TransactionID, e.SourceSeq, 3, "CHARGEBACK", clear.EventID, now+2000, now, e.AuthorizationDate, e.Currency, e.AmountMinor, e.MerchantID, e.IssuerBankID, e.AcquirerBankID, e.ReferenceVersion, req.Epoch, req.CloseDay)
			if err != nil {
				t.Fatal(err)
			}
			writer, err := s.DB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Rollback()
			if _, err = writer.Exec(`SELECT pg_advisory_xact_lock(72003)`); err != nil {
				t.Fatal(err)
			}
			wait, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			_, err = s.ReceiveLifecycle(wait, late)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("receipt while close lock held: %v, want deadline exceeded", err)
			}
			if err = writer.Rollback(); err != nil {
				t.Fatal(err)
			}
			after, err := s.ReceiveLifecycle(ctx, late)
			if err != nil || after.CloseDay != c.want || after.SealEpoch != 1 {
				t.Fatalf("after seal: %+v err=%v, want day=%s epoch=1", after, err, c.want)
			}
			var payload, outbox []byte
			var day string
			var epoch int64
			err = s.DB.QueryRow(`SELECT l.close_day::text, l.seal_epoch, l.payload_json, o.payload FROM lifecycle_receipts l JOIN outbox o USING(event_id) WHERE l.event_id=$1`, late.EventID).Scan(&day, &epoch, &payload, &outbox)
			if err != nil || day != after.CloseDay || epoch != after.SealEpoch {
				t.Fatalf("stored metadata: %s/%d err=%v", day, epoch, err)
			}
			for _, data := range [][]byte{payload, outbox} {
				var stored lifecycle.Event
				if err = json.Unmarshal(data, &stored); err != nil {
					t.Fatal(err)
				}
				if err = stored.Validate(); err != nil || stored.CloseDay != day || stored.SealEpoch != epoch || stored.AuthorizationDate != "2026-10-08" {
					t.Fatalf("stored event: %+v err=%v", stored, err)
				}
			}
			if _, err = s.DB.Exec(`UPDATE close_days SET state='COMPLETE' WHERE run_id=$1 AND day<$2::date`, r.ID, c.want); err != nil {
				t.Fatal(err)
			}
			if _, err = s.RequestClose(ctx, r.ID, c.want, CloseRequest{}); err != nil {
				t.Fatal(err)
			}
			retry, err = s.ReceiveLifecycle(ctx, late)
			if err != nil || retry != after {
				t.Fatalf("late retry after next seal: %+v err=%v want %+v", retry, err, after)
			}
		})
	}
}
