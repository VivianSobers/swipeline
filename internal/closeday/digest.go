package closeday

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/big"
)

type Entry struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	PayloadHash string `json:"payload_hash"`
}

type Digest struct {
	Count uint64 `json:"count"`
	Sum   string `json:"sum"`
}

// Compute reconciles unique typed IDs and their immutable payload hashes.
// A repeated typed ID with different content is a conflict.
func Compute(runID, day string, entries []Entry) (Digest, Digest, error) {
	type typedID struct{ kind, id string }
	seen := make(map[typedID]string)
	var ids, content big.Int
	for _, entry := range entries {
		key := typedID{entry.Kind, entry.ID}
		if previous, ok := seen[key]; ok {
			if previous != entry.PayloadHash {
				return Digest{}, Digest{}, fmt.Errorf("conflicting payload hash for %s ID %q", entry.Kind, entry.ID)
			}
			continue
		}
		seen[key] = entry.PayloadHash
		ids.Add(&ids, hashFields(runID, day, entry.Kind, entry.ID))
		content.Add(&content, hashFields(entry.ID, entry.PayloadHash))
	}
	modulus := new(big.Int).Lsh(big.NewInt(1), 256)
	ids.Mod(&ids, modulus)
	content.Mod(&content, modulus)
	count := uint64(len(seen))
	return Digest{count, fmt.Sprintf("%064x", &ids)}, Digest{count, fmt.Sprintf("%064x", &content)}, nil
}

func hashFields(fields ...string) *big.Int {
	h := sha256.New()
	var size [8]byte
	for _, field := range fields {
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		h.Write(size[:])
		h.Write([]byte(field))
	}
	return new(big.Int).SetBytes(h.Sum(nil))
}
