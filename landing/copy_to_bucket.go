package landing

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

// CopyProgress is how far a copy has come.
type CopyProgress struct {
	Checked, Blobs int
	Held, Copied   int
	CopiedBytes    int64
	VolumeBytes    int64
}

// CopyReport is what a copy of a volume's blobs into a bucket found.
type CopyReport struct {
	// VolumeBlobs counts the blobs on the volume, and VolumeBytes their size.
	VolumeBlobs int
	VolumeBytes int64
	// BucketObjects counts the bucket's objects as the copy's last listing
	// read them, after every put.
	BucketObjects int
	// Held counts the blobs that the bucket already held under a SHA-256 it
	// checked, and Copied the blobs this copy put.
	Held        int
	Copied      int
	CopiedBytes int64
	// NotBlobs is each file on the volume that is not a blob, by its path
	// below the volume's sha256 directory.
	NotBlobs []string
	// Differ is each blob on the volume that the bucket lacks or holds unlike
	// it, by its key in the bucket.
	Differ []CopyDifference
}

// CopyDifference is one blob that the bucket lacks or holds unlike the volume.
type CopyDifference struct {
	Key    string
	Reason string
}

// Alike says whether the bucket holds every blob on the volume.
func (r CopyReport) Alike() bool { return len(r.Differ) == 0 }

// CopyToBucket puts each blob of the volume at dir into bucket, where the
// bucket lacks it or holds it under no SHA-256 it checked, with workers puts
// at once. Each put names the blob's SHA-256, so the bucket refuses a file
// that does not hash to its name. It then lists the bucket again, and
// compares that listing with the volume by key and size. It reads the volume
// and writes nothing there, so a copy can stop and run again, and a run after
// a whole copy puts nothing. It calls progress after each blob. It answers an
// error only where it could not list the volume or the bucket.
func CopyToBucket(ctx context.Context, dir string, bucket Bucket, workers int, progress func(CopyProgress)) (CopyReport, error) {
	var report CopyReport
	files, err := walkVolume(dir)
	if err != nil {
		return report, fmt.Errorf("list the volume %s: %w", dir, err)
	}
	before, err := bucket.Objects(ctx)
	if err != nil {
		return report, err
	}
	sizes := map[string]int64{}
	for _, o := range before {
		if o.SHA256 != "" {
			sizes[o.SHA256] = o.Size
		}
	}
	var blobs []stored
	for _, f := range files {
		if f.sha256 == "" {
			report.NotBlobs = append(report.NotBlobs, f.temp)
			continue
		}
		blobs = append(blobs, f)
		report.VolumeBlobs++
		report.VolumeBytes += f.size
	}

	var mu sync.Mutex
	failed := map[string]string{}
	seen := CopyProgress{Blobs: len(blobs), VolumeBytes: report.VolumeBytes}
	queue := make(chan stored)
	var wg sync.WaitGroup
	for range max(workers, 1) {
		wg.Go(func() {
			for f := range queue {
				put, reason := copyOne(ctx, dir, bucket, f, sizes)
				mu.Lock()
				seen.Checked++
				switch {
				case reason != "":
					failed[f.sha256] = reason
				case put:
					seen.Copied++
					seen.CopiedBytes += f.size
				default:
					seen.Held++
				}
				if progress != nil {
					progress(seen)
				}
				mu.Unlock()
			}
		})
	}
	for _, f := range blobs {
		if ctx.Err() != nil {
			break
		}
		queue <- f
	}
	close(queue)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return report, err
	}
	report.Held, report.Copied, report.CopiedBytes = seen.Held, seen.Copied, seen.CopiedBytes

	after, err := bucket.Objects(ctx)
	if err != nil {
		return report, err
	}
	report.BucketObjects = len(after)
	listed := map[string]int64{}
	for _, o := range after {
		if o.SHA256 != "" {
			listed[o.SHA256] = o.Size
		}
	}
	for _, f := range blobs {
		key := "sha256/" + f.sha256
		size, ok := listed[f.sha256]
		switch {
		case failed[f.sha256] != "":
			report.Differ = append(report.Differ, CopyDifference{Key: key, Reason: failed[f.sha256]})
		case !ok:
			report.Differ = append(report.Differ, CopyDifference{Key: key, Reason: "the bucket lists no such object"})
		case size != f.size:
			report.Differ = append(report.Differ, CopyDifference{
				Key: key, Reason: fmt.Sprintf("the bucket holds %d bytes, and the volume %d", size, f.size),
			})
		}
	}
	slices.SortFunc(report.Differ, func(a, b CopyDifference) int { return strings.Compare(a.Key, b.Key) })
	return report, nil
}

// copyOne puts f into bucket unless the bucket holds it at its size under the
// SHA-256 it names. It says whether it put f, or why f is not in the bucket.
func copyOne(ctx context.Context, dir string, bucket Bucket, f stored, sizes map[string]int64) (bool, string) {
	if size, ok := sizes[f.sha256]; ok && size == f.size {
		checked, err := bucket.Verified(ctx, f.sha256)
		if err != nil && !errors.Is(err, ErrNotInBucket) {
			return false, err.Error()
		}
		if checked == f.sha256 {
			return false, ""
		}
	}
	file, err := os.Open(filepath.Join(dir, "sha256", f.sha256[:2], f.sha256[2:]))
	if err != nil {
		return false, fmt.Sprintf("the volume's file could not be read: %v", err)
	}
	defer func() { _ = file.Close() }()
	err = bucket.Put(ctx, f.sha256, file, f.size)
	if errors.Is(err, ErrDigestMismatch) {
		return false, "the volume's file does not hash to its name, so the bucket refused it"
	}
	if err != nil {
		return false, err.Error()
	}
	return true, ""
}
