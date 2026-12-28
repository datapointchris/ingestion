package landing

import (
	"context"
	"errors"
	"time"

	"github.com/datapointchris/ingestion/store"
)

// LeftoverAfter is how old a temporary file is before the report names it,
// since a younger one may be a write still running.
const LeftoverAfter = time.Hour

// Unpaired is every place the blob store and the blob rows disagree, and
// every blob that nothing names, as git fsck names dangling and missing
// objects. The store is the bucket, and the volume where it is read. It
// deletes nothing.
type Unpaired struct {
	// Files counts the blobs in the store, and Rows the blob rows.
	Files int
	Rows  int
	// Unrowed is each blob in the store that no row names, such as the
	// bytes of a landing whose transaction failed.
	Unrowed []StoredFile
	// Missing is each blob row whose bytes neither the store nor a live home
	// holds, as Open decides it.
	Missing []store.Blob
	// Leftovers is each file in the store that is not a blob, such as a
	// temporary file older than LeftoverAfter.
	Leftovers []StoredFile
	// Unnamed is each blob row older than LeftoverAfter that no item, owner,
	// home or output names. One example is a page that a poll or a parse kept for an
	// item that already held its bytes. Another is a page kept by a poll or a
	// parse whose report never landed. A younger row may be a page that waits
	// on its report.
	Unnamed []store.Blob
}

// StoredFile is one file in the store. A blob is named by its SHA-256, and
// any other file by its path below the store's sha256 directory or prefix.
type StoredFile struct {
	SHA256     string
	Path       string
	SizeBytes  int64
	ModifiedTS string
}

// Unpaired lists the store and reads every blob row, and answers where the
// two disagree and which rows nothing names.
func (l *Lander) Unpaired(ctx context.Context) (Unpaired, error) {
	var u Unpaired
	files, err := l.blobs.walk(ctx)
	if err != nil {
		return u, err
	}
	rows, err := l.store.Blobs(ctx)
	if err != nil {
		return u, err
	}
	u.Rows = len(rows)
	rowed := map[string]bool{}
	for _, r := range rows {
		rowed[r.SHA256] = true
	}
	held := map[string]bool{}
	now := l.store.Now()
	for _, f := range files {
		file := StoredFile{SHA256: f.sha256, Path: f.temp, SizeBytes: f.size, ModifiedTS: store.Stamp(f.modified)}
		switch {
		case f.sha256 == "":
			if now.Sub(f.modified) > LeftoverAfter {
				u.Leftovers = append(u.Leftovers, file)
			}
		case !rowed[f.sha256]:
			u.Files++
			u.Unrowed = append(u.Unrowed, file)
		default:
			u.Files++
			held[f.sha256] = true
		}
	}
	for _, r := range rows {
		if held[r.SHA256] {
			continue
		}
		b, err := l.Open(ctx, r.SHA256)
		if errors.Is(err, ErrBytesMissing) {
			u.Missing = append(u.Missing, r)
			continue
		}
		if err != nil {
			return u, err
		}
		_ = b.Close()
	}
	if u.Unnamed, err = l.store.UnnamedBlobs(ctx, store.Stamp(now.Add(-LeftoverAfter))); err != nil {
		return u, err
	}
	return u, nil
}
