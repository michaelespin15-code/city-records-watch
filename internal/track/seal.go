package track

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// Seal is the digest of one day of events, chained to the day before.
type Seal struct {
	Day    string `json:"day"`
	Events int    `json:"events"`
	Hash   string `json:"hash"`
}

// Event is a stored change.
type Event struct {
	ID      int64  `json:"id"`
	Dataset string `json:"dataset"`
	Key     string `json:"key"`
	Scan    string `json:"scan"`
	Column  string `json:"field,omitempty"`
	Old     string `json:"old"`
	New     string `json:"new"`
	Kind    string `json:"kind"`
	SeenAt  string `json:"first_seen"`
}

// Chain digests events that are already in their stored order. The row id is
// left out, so two runs over the same input give the same digests.
func Chain(events []Event) []Seal {
	var seals []Seal
	previous := ""
	for start := 0; start < len(events); {
		day := events[start].SeenAt[:10]
		h := sha256.New()
		h.Write([]byte(previous))
		end := start
		for ; end < len(events) && events[end].SeenAt[:10] == day; end++ {
			e := events[end]
			line, _ := json.Marshal([]string{e.Dataset, e.Key, e.Scan, e.Column, e.Old, e.New, e.Kind, e.SeenAt})
			h.Write(append(line, '\n'))
		}
		previous = hex.EncodeToString(h.Sum(nil))
		seals = append(seals, Seal{Day: day, Events: end - start, Hash: previous})
		start = end
	}
	return seals
}
