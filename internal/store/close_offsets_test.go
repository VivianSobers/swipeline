package store

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/VivianSobers/swipeline/internal/closeday"
	"github.com/VivianSobers/swipeline/internal/contract"
	"github.com/VivianSobers/swipeline/internal/lifecycle"
)

func TestCloseOffsetsAfterDrainAndResume(t *testing.T) {
	s := database(t)
	r, e := fixture(t, s)
	ctx := context.Background()
	req := admitAt(t, s, e, time.Now().Add(time.Minute))
	finalize(t, s, Choice{ID: e.TransactionID, Proposal: approval(req)})
	clear, err := lifecycle.New(r.ID, e.TransactionID, e.SourceSeq, 2, "CLEAR", e.EventID,
		e.EventTimeMS+1000, e.ProducedAtMS, r.Day, e.Currency, e.AmountMinor, e.MerchantID,
		e.IssuerBankID, e.AcquirerBankID, e.ReferenceVersion, req.Epoch, req.CloseDay)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.ReceiveLifecycle(ctx, clear); err != nil {
		t.Fatal(err)
	}
	next := sibling(t, e, "pending")
	pending := admitAt(t, s, next, time.Now().Add(time.Minute))
	decisions := []closeday.Entry{
		{Kind: "decision", ID: contract.ID(e.TransactionID, "decision"), PayloadHash: e.PayloadHash},
		{Kind: "decision", ID: contract.ID(next.TransactionID, "decision"), PayloadHash: next.PayloadHash},
	}
	life := []closeday.Entry{{Kind: "lifecycle", ID: clear.EventID, PayloadHash: clear.PayloadHash}}
	d, _, _ := closeday.Compute(r.ID, r.Day, decisions)
	l, _, _ := closeday.Compute(r.ID, r.Day, life)
	_, content, _ := closeday.Compute(r.ID, r.Day, append(decisions, life...))
	request := CloseRequest{DecisionCount: 2, LifecycleCount: 1, DecisionDigest: d.Sum, LifecycleDigest: l.Sum, ContentDigest: content.Sum}
	check := func(want map[string]map[string]int64) {
		t.Helper()
		if _, err := s.RequestClose(ctx, r.ID, r.Day, request); err != nil {
			t.Fatal(err)
		}
		var raw []byte
		if err := s.DB.QueryRow(`SELECT seal_offsets FROM close_days WHERE run_id=$1 AND day=$2`, r.ID, r.Day).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var got map[string]map[string]int64
		if raw != nil {
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatal(err)
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("seal offsets: got %s, want %v", raw, want)
		}
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := s.DB.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE runs SET seal_epoch=7 WHERE run_id=$1`, r.ID)
	check(nil)
	exec(`UPDATE outbox SET sent_at=clock_timestamp(), broker_offset=10, partition=0 WHERE payload->>'run_id'=$1`, r.ID)
	check(nil) // The pending outcome can still enqueue its final.
	finalize(t, s, Choice{ID: next.TransactionID, Proposal: approval(pending)})
	check(nil)
	exec(`UPDATE outbox SET sent_at=clock_timestamp(), broker_offset=NULL WHERE event_id=$1`, contract.ID(next.TransactionID, "decision"))
	check(nil)
	for _, row := range []struct {
		id        string
		partition int
		offset    int64
	}{
		{next.EventID, 0, 20},
		{contract.ID(e.TransactionID, "decision"), 0, 30},
		{contract.ID(next.TransactionID, "decision"), 1, 40},
		{clear.EventID, 2, 50},
	} {
		exec(`UPDATE outbox SET sent_at=clock_timestamp(), partition=$2, broker_offset=$3 WHERE event_id=$1`, row.id, row.partition, row.offset)
	}
	for _, metadata := range []string{
		`{"close_day":"2026-10-09","seal_epoch":0}`,
		`{"seal_epoch":8}`,
		`{"run_id":"unrelated"}`,
	} {
		exec(`INSERT INTO outbox(event_id, topic, key, partition, payload)
			SELECT event_id || $2, topic, key, partition, payload || $2::jsonb FROM outbox WHERE event_id=$1`, clear.EventID, metadata)
	}
	want := map[string]map[string]int64{
		"swipeline.auth.requests.v1": {"0": 21},
		"swipeline.decisions.raw.v1": {"0": 31, "1": 41},
		"swipeline.lifecycle.v1":     {"2": 51},
	}
	check(want)
	s = &Store{DB: s.DB} // Resume with no process-local seal state.
	exec(`UPDATE outbox SET broker_offset=broker_offset+100 WHERE payload->>'run_id'=$1 AND sent_at IS NOT NULL`, r.ID)
	check(want)
}

func TestCloseOffsetsEmptyAndBlocked(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty", true: "blocked"}[blocked], func(t *testing.T) {
			s := database(t)
			r, _ := fixture(t, s)
			request := CloseRequest{DecisionDigest: strings.Repeat("0", 64), LifecycleDigest: strings.Repeat("0", 64), ContentDigest: strings.Repeat("0", 64)}
			if blocked {
				request.DecisionCount = 1
			}
			if _, err := s.RequestClose(context.Background(), r.ID, r.Day, request); err != nil {
				t.Fatal(err)
			}
			var offsets *string
			if err := s.DB.QueryRow(`SELECT seal_offsets::text FROM close_days WHERE run_id=$1 AND day=$2`, r.ID, r.Day).Scan(&offsets); err != nil {
				t.Fatal(err)
			}
			if blocked && offsets != nil || !blocked && (offsets == nil || *offsets != "{}") {
				t.Fatalf("blocked=%v seal offsets=%v", blocked, offsets)
			}
		})
	}
}
