package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/VivianSobers/swipeline/internal/auth"
	"github.com/VivianSobers/swipeline/internal/contract"
	"github.com/VivianSobers/swipeline/internal/store"
)

func TestAuthorizationClosingDayHTTP(t *testing.T) {
	for _, state := range []string{"CLOSING", "FROZEN", "COMPLETE"} {
		t.Run(state, func(t *testing.T) {
			s, run, e := service(t)
			ctx := context.Background()
			if err := s.DB.Register(ctx, run); err != nil {
				t.Fatal(err)
			}
			rows, err := s.DB.Admit(ctx, []store.Input{{Event: e, Received: time.Now().Add(-time.Second).UnixMilli()}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.DB.RequestClose(ctx, run.ID, run.Day, store.CloseRequest{}); err != nil {
				t.Fatal(err)
			}
			if _, err = s.DB.DB.Exec(`UPDATE close_days SET state=$3 WHERE run_id=$1 AND day=$2`, run.ID, run.Day, state); err != nil {
				t.Fatal(err)
			}
			again, err := s.DB.Admit(ctx, []store.Input{{Event: e, Received: time.Now().UnixMilli()}})
			if err != nil || !reflect.DeepEqual(again, rows) {
				t.Fatalf("pending retry: rows=%+v err=%v", again, err)
			}
			finals, err := s.DB.Finalize(ctx, []store.Choice{{ID: e.TransactionID}})
			if err != nil || finals[0].Final == nil {
				t.Fatalf("finalize: rows=%+v err=%v", finals, err)
			}
			w := invoke(s, http.MethodPost, "/v1/authorizations", e, e.TransactionID)
			var got auth.Final
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil || !reflect.DeepEqual(&got, finals[0].Final) {
				t.Fatalf("final retry: HTTP %d %s", w.Code, w.Body.String())
			}
			b := e.Business
			b.TransactionID = contract.ID(e.TransactionID, "new")
			b.SourceSeq++
			g, err := contract.New(b, e.ProducedAtMS)
			if err != nil {
				t.Fatal(err)
			}
			w = invoke(s, http.MethodPost, "/v1/authorizations", g, g.TransactionID)
			if w.Code != http.StatusConflict || w.Body.String() != "{\"error\":\"DAY_CLOSED\"}\n" {
				t.Errorf("new authorization: HTTP %d %s, want 409 DAY_CLOSED", w.Code, w.Body.String())
			}
			if _, err = s.DB.Lookup(ctx, g.TransactionID); !errors.Is(err, sql.ErrNoRows) {
				t.Errorf("rejected authorization persisted: %v", err)
			}
			var accepted, outbox int
			err = s.DB.DB.QueryRow(`SELECT accepted_count, (SELECT count(*) FROM outbox WHERE payload->>'run_id'=$1) FROM runs WHERE run_id=$1`, run.ID).Scan(&accepted, &outbox)
			if err != nil || accepted != 1 || outbox != 2 {
				t.Fatalf("admission side effects: accepted=%d outbox=%d err=%v", accepted, outbox, err)
			}
		})
	}
}
