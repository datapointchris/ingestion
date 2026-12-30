package handover

import (
	"strings"
	"testing"

	"github.com/datapointchris/ingestion/store"
)

// A home that joins WholeHomes moves the digest of each item below it, so
// `hand-over send --changed` queues each one once, and leaves the digest of
// every other item as it was, so no other item is handed over again.
func TestAHomeHandedOverWholeMovesTheDigestOfItsItemsAlone(t *testing.T) {
	under := func(key, root string) store.ItemRecords {
		blob := &store.Blob{SHA256: strings.Repeat(key[:1], 64), MediaType: "application/pdf", SizeBytes: 10}
		r := store.ItemRecords{Item: store.Item{Key: key}, Blob: blob}
		if root != "" {
			r.Homes = []store.Home{{BlobSHA256: blob.SHA256, Root: root, Path: "shelf/a.pdf"}}
		}
		return r
	}
	for _, c := range []struct {
		name  string
		item  store.ItemRecords
		moves bool
	}{
		{"a book below the home", under("a", "books"), true},
		{"a deck below another home", under("b", "slides"), false},
		{"a file with no home", under("c", ""), false},
	} {
		before, err := Digest(c.item, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		after, err := Digest(c.item, nil, WholeHomes{"books"})
		if err != nil {
			t.Fatal(err)
		}
		if moved := before != after; moved != c.moves {
			t.Errorf("%s: books handed over whole moved its digest %t, want %t", c.name, moved, c.moves)
		}
	}
}
