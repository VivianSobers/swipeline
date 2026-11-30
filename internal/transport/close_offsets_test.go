package transport

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/VivianSobers/swipeline/internal/closeday"
	"github.com/VivianSobers/swipeline/internal/contract"
	"github.com/VivianSobers/swipeline/internal/store"
)

func TestRelayCapturesSealOffsets(t *testing.T) {
	s, brokers := live(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	row := admitted(t, s, time.Now().Add(-time.Second))
	if _, err := s.Finalize(ctx, []store.Choice{{ID: row.Request.TransactionID}}); err != nil {
		t.Fatal(err)
	}
	entries := []closeday.Entry{{Kind: "decision", ID: contract.ID(row.Request.TransactionID, "decision"), PayloadHash: row.Request.PayloadHash}}
	d, content, _ := closeday.Compute(row.Request.RunID, row.Request.CloseDay, entries)
	l, _, _ := closeday.Compute(row.Request.RunID, row.Request.CloseDay, nil)
	request := store.CloseRequest{DecisionCount: 1, DecisionDigest: d.Sum, LifecycleDigest: l.Sum, ContentDigest: content.Sum}
	if _, err := s.RequestClose(ctx, row.Request.RunID, row.Request.CloseDay, request); err != nil {
		t.Fatal(err)
	}
	p, err := Producer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var raw []byte
	for {
		if _, err := RelayOnce(ctx, s, p); err != nil {
			t.Fatal(err)
		}
		var remaining int
		if err := s.DB.QueryRowContext(ctx, `SELECT count(*) FROM outbox WHERE payload->>'run_id'=$1 AND sent_at IS NULL`, row.Request.RunID).Scan(&remaining); err != nil {
			t.Fatal(err)
		}
		if remaining == 0 {
			break
		}
	}
	if err := s.DB.QueryRowContext(ctx, `SELECT seal_offsets FROM close_days WHERE run_id=$1 AND day=$2`, row.Request.RunID, row.Request.CloseDay).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if raw == nil {
		t.Fatal("relay drained without capturing seal offsets")
	}
	var offsets map[string]map[int32]int64
	if err := json.Unmarshal(raw, &offsets); err != nil || len(offsets) != 2 {
		t.Fatalf("seal offsets: %s err=%v", raw, err)
	}
	for _, topic := range []string{"swipeline.auth.requests.v1", "swipeline.decisions.raw.v1"} {
		var partition int32
		var offset int64
		if err := s.DB.QueryRowContext(ctx, `SELECT partition, broker_offset FROM outbox WHERE payload->>'run_id'=$1 AND topic=$2`, row.Request.RunID, topic).Scan(&partition, &offset); err != nil {
			t.Fatal(err)
		}
		if got := offsets[topic][partition]; got != offset+1 {
			t.Fatalf("%s/%d: end offset=%d, acknowledged offset=%d", topic, partition, got, offset)
		}
	}
	if _, err := s.DB.ExecContext(ctx, `UPDATE close_days SET seal_offsets=NULL WHERE run_id=$1 AND day=$2`, row.Request.RunID, row.Request.CloseDay); err != nil {
		t.Fatal(err)
	}
	if _, err := RelayOnce(ctx, s, p); err != nil {
		t.Fatal(err)
	}
	var resumed []byte
	if err := s.DB.QueryRowContext(ctx, `SELECT seal_offsets FROM close_days WHERE run_id=$1 AND day=$2`, row.Request.RunID, row.Request.CloseDay).Scan(&resumed); err != nil || string(resumed) != string(raw) {
		t.Fatalf("resume after acknowledged sends: offsets=%s want=%s err=%v", resumed, raw, err)
	}
}
