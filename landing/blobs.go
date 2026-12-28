package landing

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// tempPrefix starts the name of each file that a write has not yet renamed into place.
const tempPrefix = ".landing-"

var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// CheckSHA256 says why sum is not a SHA-256 in lowercase hex. A blob is stored
// and asked for under that name alone.
func CheckSHA256(sum string) error {
	if !sha256Pattern.MatchString(sum) {
		return fmt.Errorf("a blob is named by its SHA-256 in 64 lowercase hex, not %q", sum)
	}
	return nil
}

// ErrNotInBucket is a blob that the bucket holds no object of.
var ErrNotInBucket = errors.New("the bucket holds no such blob")

// BucketKeyPrefix starts the key of every blob in a bucket.
const BucketKeyPrefix = "sha256/"

// BucketKey is the key that a bucket keeps the blob named sum under.
func BucketKey(sum string) string { return BucketKeyPrefix + sum }

// sumOfBucketKey is the SHA-256 that key names, and empty where key is no
// blob's.
func sumOfBucketKey(key string) string {
	sum, ok := strings.CutPrefix(key, BucketKeyPrefix)
	if !ok || CheckSHA256(sum) != nil {
		return ""
	}
	return sum
}

// Bucket is an object store that keeps each blob under its BucketKey. A put
// names the bytes' SHA-256, and the store refuses other bytes, so an object
// is the bytes its key names.
type Bucket interface {
	Name() string
	// Put keeps size bytes of body as sum's object, and answers
	// ErrDigestMismatch where the store read other bytes.
	Put(ctx context.Context, sum string, body io.ReadSeeker, size int64) error
	// Get reads sum's bytes from offset on, and answers how many the body
	// holds, or ErrNotInBucket.
	Get(ctx context.Context, sum string, offset int64) (io.ReadCloser, int64, error)
	// Objects lists every object whose key starts with BucketKeyPrefix.
	Objects(ctx context.Context) ([]BucketObject, error)
	// Verified answers the SHA-256 that the store checked when it kept sum's
	// object, empty where it checked none, or ErrNotInBucket.
	Verified(ctx context.Context, sum string) (string, error)
}

// BucketObject is one object in a bucket, by its key.
type BucketObject struct {
	Key      string
	Size     int64
	Modified time.Time
}

// Blobs keeps bytes under their SHA-256, in a bucket or on a volume. The
// volume holds them as <dir>/sha256/<first two>/<rest>. A blob is written
// once and never changes, so a reader needs no lock.
type Blobs struct {
	// dir is the volume. Without a bucket it holds every blob. With one, a
	// blob that the bucket lacks is read there, and nothing is written there.
	// It is empty where no volume is read.
	dir    string
	bucket Bucket
}

// OpenBlobs keeps blobs on the volume at dir, creating it where it is missing.
func OpenBlobs(dir string) (*Blobs, error) {
	if err := os.MkdirAll(volumeRoot(dir), 0o750); err != nil {
		return nil, fmt.Errorf("create the blob volume: %w", err)
	}
	return &Blobs{dir: dir}, nil
}

// OpenBucketBlobs keeps blobs in bucket. Where fallback names a volume, a
// blob that the bucket lacks is read from it, until a copy has put every
// blob there into the bucket. An empty fallback reads the bucket alone.
func OpenBucketBlobs(bucket Bucket, fallback string) *Blobs {
	return &Blobs{dir: fallback, bucket: bucket}
}

// Written is what a write learned of the bytes it kept.
type Written struct {
	SHA256 string
	// MD5 names the bytes for a reader that keys by it, as sioyek keys a
	// book's annotations. It secures nothing.
	MD5  string
	Size int64
}

// Path is where the volume keeps the bytes named sum.
func (b *Blobs) Path(sum string) string { return volumePath(b.dir, sum) }

// volumePath is where the volume at dir keeps the bytes named sum.
func volumePath(dir, sum string) string {
	return filepath.Join(volumeRoot(dir), sum[:2], sum[2:])
}

// volumeRoot is the directory that the volume at dir keeps its blobs below.
func volumeRoot(dir string) string { return filepath.Join(dir, "sha256") }

// ErrDigestMismatch is bytes whose SHA-256 is not the one their writer named.
var ErrDigestMismatch = errors.New("the bytes' SHA-256 is not the one named")

// Write keeps r's bytes under their SHA-256, so a row naming them is never
// written before they are kept. It writes a temporary file of a unique name.
// On the volume it syncs the file, renames it into place and syncs its
// directory. With a bucket it puts the file, naming its SHA-256, then removes
// it. Where want names a SHA-256, bytes of another are refused before they
// are kept. A failed write removes its temporary file.
func (b *Blobs) Write(ctx context.Context, r io.Reader, want string) (Written, error) {
	spool := os.TempDir()
	if b.bucket == nil {
		spool = volumeRoot(b.dir)
	}
	tmp, err := os.CreateTemp(spool, tempPrefix+"*")
	if err != nil {
		return Written{}, fmt.Errorf("start a blob: %w", err)
	}
	kept := false
	defer func() {
		_ = tmp.Close()
		if !kept || b.bucket != nil {
			_ = os.Remove(tmp.Name())
		}
	}()
	sum, digest := sha256.New(), md5.New()
	size, err := io.Copy(io.MultiWriter(tmp, sum, digest), r)
	if err != nil {
		return Written{}, fmt.Errorf("write a blob: %w", err)
	}
	w := Written{SHA256: hex.EncodeToString(sum.Sum(nil)), MD5: hex.EncodeToString(digest.Sum(nil)), Size: size}
	if want != "" && want != w.SHA256 {
		return Written{}, fmt.Errorf("%w: named %s, read %s", ErrDigestMismatch, want, w.SHA256)
	}
	if b.bucket != nil {
		if _, err := tmp.Seek(0, io.SeekStart); err != nil {
			return Written{}, fmt.Errorf("rewind a blob: %w", err)
		}
		if err := b.bucket.Put(ctx, w.SHA256, tmp, size); err != nil {
			return Written{}, err
		}
		kept = true
		return w, nil
	}
	if err := tmp.Sync(); err != nil {
		return Written{}, fmt.Errorf("sync a blob: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return Written{}, fmt.Errorf("close a blob: %w", err)
	}
	target := b.Path(w.SHA256)
	if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
		return Written{}, fmt.Errorf("create a blob's directory: %w", err)
	}
	// Bytes already there are these same bytes, so the rename replaces them
	// with themselves, and repairs a file that was damaged since.
	if err := os.Rename(tmp.Name(), target); err != nil {
		return Written{}, fmt.Errorf("move a blob into place: %w", err)
	}
	kept = true
	if err := syncDir(filepath.Dir(target)); err != nil {
		return Written{}, err
	}
	return w, nil
}

// errNotHeld is a blob that neither the bucket nor the volume holds.
var errNotHeld = errors.New("the blob store holds no such blob")

// bucketUnread is a blob that the volume lacks, asked of a bucket that could
// not answer. A home may still hold its bytes.
type bucketUnread struct{ err error }

func (e *bucketUnread) Error() string { return e.err.Error() }
func (e *bucketUnread) Unwrap() error { return e.err }

// Open opens the bytes named sum: the bucket's object, or else the volume's
// file. A blob never changes under its SHA-256, so the volume's copy serves
// as well when the bucket cannot answer. It answers errNotHeld where neither
// holds them, and a *bucketUnread where the bucket could not answer and the
// volume lacks them.
func (b *Blobs) Open(ctx context.Context, sum string) (io.ReadSeekCloser, error) {
	var unread error
	if b.bucket != nil {
		body, size, err := b.bucket.Get(ctx, sum, 0)
		if err == nil {
			return &bucketReader{ctx: ctx, bucket: b.bucket, sum: sum, size: size, body: body}, nil
		}
		if !errors.Is(err, ErrNotInBucket) {
			unread = err
		}
	}
	if b.dir != "" {
		if f, err := os.Open(b.Path(sum)); err == nil {
			return f, nil
		}
	}
	if unread != nil {
		return nil, &bucketUnread{err: unread}
	}
	return nil, errNotHeld
}

// bucketReader reads one object as a file reads, for http.ServeContent. A read
// after a seek that moved it opens a ranged read from where the seek left it.
type bucketReader struct {
	ctx    context.Context
	bucket Bucket
	sum    string
	size   int64
	// pos is where the next read starts, and at is where body's next byte is.
	pos, at int64
	body    io.ReadCloser
}

func (r *bucketReader) Read(p []byte) (int, error) {
	if r.pos >= r.size {
		return 0, io.EOF
	}
	if r.body == nil || r.at != r.pos {
		if r.body != nil {
			_ = r.body.Close()
			r.body = nil
		}
		body, _, err := r.bucket.Get(r.ctx, r.sum, r.pos)
		if err != nil {
			return 0, err
		}
		r.body, r.at = body, r.pos
	}
	n, err := r.body.Read(p)
	r.pos += int64(n)
	r.at += int64(n)
	return n, err
}

func (r *bucketReader) Seek(offset int64, whence int) (int64, error) {
	next := offset
	switch whence {
	case io.SeekCurrent:
		next += r.pos
	case io.SeekEnd:
		next += r.size
	}
	if next < 0 {
		return r.pos, fmt.Errorf("seek to %d, before the start of %s", next, r.sum)
	}
	r.pos = next
	return next, nil
}

func (r *bucketReader) Close() error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	return err
}

// Hash reads r whole and answers its SHA-256, MD5 and size, keeping nothing.
func Hash(r io.Reader) (Written, error) {
	sum, digest := sha256.New(), md5.New()
	size, err := io.Copy(io.MultiWriter(sum, digest), r)
	if err != nil {
		return Written{}, err
	}
	return Written{SHA256: hex.EncodeToString(sum.Sum(nil)), MD5: hex.EncodeToString(digest.Sum(nil)), Size: size}, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open a blob's directory: %w", err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync a blob's directory: %w", err)
	}
	return nil
}

// stored is one file in the store: a blob under its SHA-256, or a file that
// is no blob, such as a temporary file that no rename finished.
type stored struct {
	sha256   string
	temp     string
	size     int64
	modified time.Time
}

// walk lists every blob in the bucket, then every file on the volume whose
// blob the bucket does not hold.
func (b *Blobs) walk(ctx context.Context) ([]stored, error) {
	var out []stored
	inBucket := map[string]bool{}
	if b.bucket != nil {
		objects, err := b.bucket.Objects(ctx)
		if err != nil {
			return nil, err
		}
		for _, o := range objects {
			sum := sumOfBucketKey(o.Key)
			if sum == "" {
				out = append(out, stored{temp: strings.TrimPrefix(o.Key, BucketKeyPrefix), size: o.Size, modified: o.Modified})
				continue
			}
			inBucket[sum] = true
			out = append(out, stored{sha256: sum, size: o.Size, modified: o.Modified})
		}
	}
	if b.dir == "" {
		return out, nil
	}
	files, err := walkVolume(b.dir)
	if err != nil {
		return nil, err
	}
	for _, f := range files {
		if f.sha256 == "" || !inBucket[f.sha256] {
			out = append(out, f)
		}
	}
	return out, nil
}

// walkVolume lists every file under the volume's sha256 directory. A volume
// whose directory is gone lists nothing. A file that a write renames or
// removes while the walk runs is left out, and every other error ends the walk.
func walkVolume(dir string) ([]stored, error) {
	root := volumeRoot(dir)
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	var out []stored
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if path != root && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		file := stored{size: info.Size(), modified: info.ModTime()}
		sum := strings.ReplaceAll(rel, string(filepath.Separator), "")
		if strings.HasPrefix(d.Name(), tempPrefix) || CheckSHA256(sum) != nil || filepath.Dir(rel) != sum[:2] {
			file.temp = rel
		} else {
			file.sha256 = sum
		}
		out = append(out, file)
		return nil
	})
	return out, err
}
