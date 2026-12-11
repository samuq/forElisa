package helpers

import (
	"cmp"
	"slices"
)

type Entry struct {
	Key   string
	Value int64
}

func SortMap(m map[string]int64) []Entry {
	entries := make([]Entry, 0, len(m))
	for k, v := range m {
		entries = append(entries, Entry{Key: k, Value: v})
	}

	// Sort descending by Value, with Key as a tie-breaker
	slices.SortFunc(entries, func(a, b Entry) int {
		if n := cmp.Compare(b.Value, a.Value); n != 0 {
			return n
		}
		return cmp.Compare(a.Key, b.Key)
	})

	return entries
}
