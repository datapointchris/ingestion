package landing_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/blobbucket"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/store"
)

// heldBucket is a bucket in memory that checks each put's SHA-256, as S3
// checks the one a put names.
type heldBucket struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func (b *heldBucket) Name() string { return "held" }

func (b *heldBucket) Put(_ context.Context, sum string, body io.ReadSeeker, size int64) error {
	raw, err := io.ReadAll(io.LimitReader(body, size))
	if err != nil {
		return err
	}
	if got := sha256.Sum256(raw); hex.EncodeToString(got[:]) != sum {
		return fmt.Errorf("%w: put names %s", landing.ErrDigestMismatch, sum)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.objects[sum] = raw
	return nil
}

func (b *heldBucket) Get(_ context.Context, sum string, offset int64) (io.ReadCloser, int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	raw, ok := b.objects[sum]
	if !ok {
		return nil, 0, landing.ErrNotInBucket
	}
	return io.NopCloser(bytes.NewReader(raw[offset:])), int64(len(raw)) - offset, nil
}

func (b *heldBucket) Objects(context.Context) ([]landing.BucketObject, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []landing.BucketObject
	for sum, raw := range b.objects {
		out = append(out, landing.BucketObject{Key: landing.BucketKey(sum), Size: int64(len(raw)), Modified: time.Now()})
	}
	return out, nil
}

func (b *heldBucket) Verified(_ context.Context, sum string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.objects[sum]; !ok {
		return "", landing.ErrNotInBucket
	}
	return sum, nil
}

// testBucket is the S3 bucket that INGESTION_TEST_BUCKET names, reached
// through the AWS_* environment, or else a bucket in memory.
func testBucket(t *testing.T) landing.Bucket {
	t.Helper()
	name := os.Getenv("INGESTION_TEST_BUCKET")
	if name == "" {
		return &heldBucket{objects: map[string][]byte{}}
	}
	b, err := blobbucket.Open(t.Context(), name, nil)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Moving blobs off the volume: a lander over the bucket reads each blob from
// the volume until the copy puts it in the bucket. The copy refuses a file
// that does not hash to its name and names it, and a second copy puts
// nothing. With no volume at all, the bucket serves each blob, a range
// included, and keeps each new one.
func TestTheCopyMovesEveryBlobOffTheVolumeAndTheBucketServesThemWithNoVolume(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	st, err := store.Open(ctx, filepath.Join(dir, "ingestion.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	volume := filepath.Join(dir, "blobs")
	onVolume, err := landing.OpenBlobs(volume)
	if err != nil {
		t.Fatal(err)
	}
	l, err := landing.New(landing.Config{Store: st, Blobs: onVolume})
	if err != nil {
		t.Fatal(err)
	}
	bodies := map[string][]byte{}
	for i := range 3 {
		body := make([]byte, 64<<10)
		_, _ = rand.Read(body)
		landed, err := l.Land(ctx, landing.Arrival{
			Connector: "freshrss", Zone: store.Outside, MediaType: "application/octet-stream",
			URL: fmt.Sprintf("https://example.com/%d", i), Body: bytes.NewReader(body),
		})
		if err != nil {
			t.Fatal(err)
		}
		records, err := st.Item(ctx, landed.Key)
		if err != nil {
			t.Fatal(err)
		}
		bodies[*records.Item.BlobSHA256] = body
	}
	damaged := onVolume.Path(sha256Hex("bytes the file no longer holds"))
	if err := os.MkdirAll(filepath.Dir(damaged), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(damaged, []byte("damaged"), 0o640); err != nil {
		t.Fatal(err)
	}

	bucket := testBucket(t)
	l, err = landing.New(landing.Config{Store: st, Blobs: landing.OpenBucketBlobs(bucket, volume)})
	if err != nil {
		t.Fatal(err)
	}
	for sum, body := range bodies {
		if got := readBlob(t, l, sum); !bytes.Equal(got, body) {
			t.Fatalf("before the copy, %s read %d bytes from the volume, want its %d", sum, len(got), len(body))
		}
	}
	report, err := landing.CopyToBucket(ctx, volume, bucket, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	damagedKey := landing.BucketKey(sha256Hex("bytes the file no longer holds"))
	if report.VolumeBlobs != 4 || report.Copied != 3 || len(report.Differ) != 1 || report.Differ[0].Key != damagedKey {
		t.Fatalf("the first copy read %+v, want 4 blobs, 3 copied, and the damaged file named", report)
	}
	if err := os.Remove(damaged); err != nil {
		t.Fatal(err)
	}
	report, err = landing.CopyToBucket(ctx, volume, bucket, 2, nil)
	if err != nil || !report.Alike() || report.Copied != 0 || report.Held != 3 || report.BucketObjects < 3 {
		t.Fatalf("the second copy read %+v, %v; want each of 3 blobs held and none copied", report, err)
	}

	l, err = landing.New(landing.Config{Store: st, Blobs: landing.OpenBucketBlobs(bucket, "")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(volume); err != nil {
		t.Fatal(err)
	}
	for sum, body := range bodies {
		b, err := l.Open(ctx, sum)
		if err != nil {
			t.Fatal(err)
		}
		served := httptest.NewRecorder()
		ask := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
		ask.Header.Set("Range", "bytes=1000-1999")
		http.ServeContent(served, ask, "", time.Time{}, b)
		_ = b.Close()
		if served.Code != http.StatusPartialContent || !bytes.Equal(served.Body.Bytes(), body[1000:2000]) {
			t.Errorf("a range of %s served %d and %d bytes with no volume, want 206 and its 1000", sum, served.Code, served.Body.Len())
		}
		if got := readBlob(t, l, sum); !bytes.Equal(got, body) {
			t.Errorf("%s read %d bytes with no volume, want its %d", sum, len(got), len(body))
		}
	}
	kept := []byte("a page that a worker kept through the blob route, after the volume went")
	if _, _, err := l.Keep(ctx, bytes.NewReader(kept), sha256Hex(string(kept)), "text/html", ""); err != nil {
		t.Fatal(err)
	}
	if got := readBlob(t, l, sha256Hex(string(kept))); !bytes.Equal(got, kept) {
		t.Errorf("a blob kept with no volume read %q, want %q", got, kept)
	}
	u, err := l.Unpaired(ctx)
	if err != nil || len(u.Missing) != 0 || slices.ContainsFunc(u.Unrowed, func(f landing.StoredFile) bool { return bodies[f.SHA256] != nil }) {
		t.Errorf("the unpaired report over the bucket read %+v, %v; want each blob under its row", u, err)
	}
}

var errStoreDown = errors.New("dial tcp: connection refused")

// downBucket is a bucket whose store does not answer a read.
type downBucket struct{ *heldBucket }

func (downBucket) Get(context.Context, string, int64) (io.ReadCloser, int64, error) {
	return nil, 0, errStoreDown
}

// While the object store's host restarts, a person still reads a book from
// its home on the NAS and a blob that only the volume holds. A blob that only
// the bucket holds answers the store's refusal, never missing bytes.
func TestWhileTheBucketCannotAnswerABookInItsHomeAndABlobOnTheVolumeStillRead(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	st, err := store.Open(ctx, filepath.Join(dir, "ingestion.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	books := t.TempDir()
	pdf := []byte("%PDF-1.7 a book on the NAS")
	if err := os.WriteFile(filepath.Join(books, "A Book.pdf"), pdf, 0o600); err != nil {
		t.Fatal(err)
	}
	homes := map[string]string{"books": books}
	volume := filepath.Join(dir, "blobs")
	onVolume, err := landing.OpenBlobs(volume)
	if err != nil {
		t.Fatal(err)
	}
	l, err := landing.New(landing.Config{Store: st, Blobs: onVolume, Homes: homes})
	if err != nil {
		t.Fatal(err)
	}
	book, err := l.Land(ctx, landing.Arrival{
		Connector: "books-folder", Zone: store.Outside, MediaType: "application/pdf",
		Home: &landing.Home{Root: "books", Path: "A Book.pdf"},
	})
	if err != nil {
		t.Fatal(err)
	}
	page := []byte("a page kept on the volume before the bucket")
	landed, err := l.Land(ctx, landing.Arrival{
		Connector: "freshrss", Zone: store.Outside, MediaType: "text/html",
		URL: "https://example.com/before", Body: bytes.NewReader(page),
	})
	if err != nil {
		t.Fatal(err)
	}
	bucket := &heldBucket{objects: map[string][]byte{}}
	l, err = landing.New(landing.Config{Store: st, Blobs: landing.OpenBucketBlobs(bucket, volume), Homes: homes})
	if err != nil {
		t.Fatal(err)
	}
	inBucket := []byte("a page kept in the bucket alone")
	if _, _, err := l.Keep(ctx, bytes.NewReader(inBucket), sha256Hex(string(inBucket)), "text/html", ""); err != nil {
		t.Fatal(err)
	}

	l, err = landing.New(landing.Config{Store: st, Blobs: landing.OpenBucketBlobs(downBucket{bucket}, volume), Homes: homes})
	if err != nil {
		t.Fatal(err)
	}
	if got := readBlob(t, l, book.SHA256); !bytes.Equal(got, pdf) {
		t.Errorf("the book read %q from its home while the store was down, want %q", got, pdf)
	}
	if got := readBlob(t, l, landed.SHA256); !bytes.Equal(got, page) {
		t.Errorf("the page read %q from the volume while the store was down, want %q", got, page)
	}
	_, err = l.Open(ctx, sha256Hex(string(inBucket)))
	if !errors.Is(err, errStoreDown) || errors.Is(err, landing.ErrBytesMissing) {
		t.Errorf("a blob in the bucket alone answered %v while the store was down, want the store's refusal", err)
	}
}

func readBlob(t *testing.T, l *landing.Lander, sum string) []byte {
	t.Helper()
	b, err := l.Open(t.Context(), sum)
	if err != nil {
		t.Fatalf("open %s: %v", sum, err)
	}
	defer func() { _ = b.Close() }()
	got, err := io.ReadAll(b)
	if err != nil {
		t.Fatalf("read %s: %v", sum, err)
	}
	return got
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
