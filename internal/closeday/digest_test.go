package closeday

import (
	"encoding/json"
	"os"
	"testing"
)

func TestDigestGolden(t *testing.T) {
	data, err := os.ReadFile("../../schemas/testdata/close_digest.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Vectors []struct {
			Name    string  `json:"name"`
			RunID   string  `json:"run_id"`
			Day     string  `json:"day"`
			Entries []Entry `json:"entries"`
			IDs     Digest  `json:"ids"`
			Content Digest  `json:"content"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Vectors) < 5 {
		t.Fatal("need at least five golden vectors")
	}
	for _, v := range fixture.Vectors {
		t.Run(v.Name, func(t *testing.T) {
			ids, content, err := Compute(v.RunID, v.Day, v.Entries)
			if err != nil {
				t.Fatal(err)
			}
			if ids != v.IDs || content != v.Content {
				t.Fatalf("got IDs %+v, content %+v; want IDs %+v, content %+v", ids, content, v.IDs, v.Content)
			}
		})
	}
}

func TestDigestRejectsChangedDuplicate(t *testing.T) {
	entries := []Entry{
		{Kind: "decision", ID: "a", PayloadHash: "0000000000000000000000000000000000000000000000000000000000000000"},
		{Kind: "decision", ID: "a", PayloadHash: "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
	}
	for _, entries := range [][]Entry{entries, {entries[1], entries[0]}} {
		if _, _, err := Compute("run", "2026-10-08", entries); err == nil {
			t.Fatal("changed payload for the same typed ID must fail")
		}
	}
}

func TestDigestSeparatesRunAndDay(t *testing.T) {
	entries := []Entry{{Kind: "decision", ID: "a", PayloadHash: "0000000000000000000000000000000000000000000000000000000000000000"}}
	base, baseContent, err := Compute("ab", "c", entries)
	if err != nil {
		t.Fatal(err)
	}
	for _, scope := range [][2]string{{"a", "bc"}, {"ab", "d"}, {"cd", "c"}} {
		ids, content, err := Compute(scope[0], scope[1], entries)
		if err != nil {
			t.Fatal(err)
		}
		if ids == base || content != baseContent {
			t.Fatal("run and day must affect only the ID digest, with unambiguous field boundaries")
		}
	}
}
