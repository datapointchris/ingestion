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
	// NotBlobs is each file on the volume that is not a blob, by its path.
	NotBlobs []string
	// Differ is each blob on the volume that the bucket lacks or holds unlike
	// it, by its key in the bucket.
	Differ []CopyDifference
}

// CopyDifference is one blob that the bucket lacks or holds unlike the volume.
// StoreFailed marks one whose put or check the store failed, such as while it
// restarted, which a later copy may mend. Only a person mends any other.
type CopyDifference struct {
	Key         string
	Reason      string
	StoreFailed bool
}

// Alike says whether the bucket holds every blob on the volume.
func (r CopyReport) Alike() bool { return len(r.Differ) == 0 }

// StoreFailures counts the differences whose put or check the store failed.
func (r CopyReport) StoreFailures() int {
	n := 0
	for _, d := range r.Differ {
		if d.StoreFailed {
			n++
		}
	}
	return n
}

// CopyToBucket puts each blob of the volume at dir into bucket, where the
// bucket lacks it or holds it under no SHA-256 it checked, with workers puts
// at once. Each put names the blob's SHA-256, so the bucket refuses a file
// that does not hash to its name. It then lists the bucket again, and
// compares that listing with the volume by key and size. It reads the volume
// and writes nothing there, so a copy can stop and run again, and a run after
// a whole copy puts nothing. A volume whose sha256 directory is gone holds no
// blob. It calls progress after each blob. It answers an error only where it
// could not list the volume or the bucket.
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
	sizes := blobSizes(before)
	var blobs []stored
	for _, f := range files {
		if f.sha256 == "" {
			report.NotBlobs = append(report.NotBlobs, filepath.Join(volumeRoot(dir), f.temp))
			continue
		}
		blobs = append(blobs, f)
		report.VolumeBlobs++
		report.VolumeBytes += f.size
	}

	var mu sync.Mutex
	failed := map[string]CopyDifference{}
	seen := CopyProgress{Blobs: len(blobs), VolumeBytes: report.VolumeBytes}
	queue := make(chan stored)
	var wg sync.WaitGroup
	for range max(workers, 1) {
		wg.Go(func() {
			for f := range queue {
				put, failure := copyOne(ctx, dir, bucket, f, sizes)
				mu.Lock()
				seen.Checked++
				switch {
				case failure.Reason != "":
					failure.Key = BucketKey(f.sha256)
					failed[f.sha256] = failure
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
	listed := blobSizes(after)
	for _, f := range blobs {
		key := BucketKey(f.sha256)
		size, ok := listed[f.sha256]
		failure, putFailed := failed[f.sha256]
		switch {
		case putFailed:
			report.Differ = append(report.Differ, failure)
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

// blobSizes maps each blob among objects to its size.
func blobSizes(objects []BucketObject) map[string]int64 {
	sizes := map[string]int64{}
	for _, o := range objects {
		if sum := sumOfBucketKey(o.Key); sum != "" {
			sizes[sum] = o.Size
		}
	}
	return sizes
}

// copyOne puts f into bucket unless the bucket holds it at its size under the
// SHA-256 it names. It says whether it put f, or why f is not in the bucket.
func copyOne(ctx context.Context, dir string, bucket Bucket, f stored, sizes map[string]int64) (bool, CopyDifference) {
	if size, ok := sizes[f.sha256]; ok && size == f.size {
		checked, err := bucket.Verified(ctx, f.sha256)
		if err != nil && !errors.Is(err, ErrNotInBucket) {
			return false, CopyDifference{Reason: err.Error(), StoreFailed: true}
		}
		if checked == f.sha256 {
			return false, CopyDifference{}
		}
	}
	file, err := os.Open(volumePath(dir, f.sha256))
	if err != nil {
		return false, CopyDifference{Reason: fmt.Sprintf("the volume's file could not be read: %v", err)}
	}
	defer func() { _ = file.Close() }()
	err = bucket.Put(ctx, f.sha256, file, f.size)
	if errors.Is(err, ErrDigestMismatch) {
		return false, CopyDifference{Reason: "the volume's file does not hash to its name, so the bucket refused it"}
	}
	if err != nil {
		return false, CopyDifference{Reason: err.Error(), StoreFailed: true}
	}
	return true, CopyDifference{}
}
