package cmd

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/datapointchris/goclikit"
	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/blobbucket"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/server"
)

var blobsCmd = &cobra.Command{
	Use:   "blobs",
	Short: "Read the bytes the service keeps under their SHA-256",
	Example: "  # each stored blob with no row, and each blob row whose bytes are missing\n" +
		"  ingestion blobs unpaired",
}

var blobsUnpairedCmd = &cobra.Command{
	Use:   "unpaired",
	Short: "List each stored blob with no row, and each blob row whose bytes are missing",
	Long: "Compares the blob store with the blob rows, as git fsck compares objects\n" +
		"with refs, and deletes nothing. The store is the bucket that [serve.blobs]\n" +
		"names, with the volume where serve reads it, or else the volume. It lists\n" +
		"each blob in the store that no row names, such as the bytes of a landing\n" +
		"whose write failed. It lists each row whose bytes neither the store nor a\n" +
		"live home holds. It lists each file in the store that is not a blob and is\n" +
		"too old for a write to be running it, such as a temporary file that no\n" +
		"rename finished.\n" +
		"\n" +
		"It also lists each blob row older than an hour that no item, owner, home or\n" +
		"output names. A poll leaves one when it keeps a page for an item that already\n" +
		"held its bytes, or when its report never lands. An owner is a record outside\n" +
		"ingestion whose file the blob holds, such as a fleet capture's screenshot.\n" +
		"\n" +
		"It exits 3 where the store and the rows disagree, because only a person can\n" +
		"fix that, and 1 where it could not compare. A blob that nothing names sets no\n" +
		"exit code, because an ordinary poll leaves one.",
	Example: "  ingestion blobs unpaired\n" +
		"  ingestion blobs unpaired --json",
	Args: cobra.NoArgs,
	RunE: runBlobsUnpaired,
}

var blobsCopyToBucketCmd = &cobra.Command{
	Use:   "copy-to-bucket",
	Short: "Put every blob on the volume into the bucket that [serve.blobs] names",
	Long: "Reads the blobs on the volume below state_dir and puts each one that the\n" +
		"bucket lacks, or holds under no SHA-256 it checked, into the bucket that\n" +
		"[serve.blobs] bucket names, reached through the AWS_* environment as serve\n" +
		"reaches it. Each put names the blob's SHA-256, so the bucket refuses a file\n" +
		"that does not hash to its name. It writes nothing on the volume, so it can\n" +
		"stop and run again, and a run after a whole copy puts nothing.\n" +
		"\n" +
		"It prints how many blobs the volume holds, its progress every ten seconds,\n" +
		"and then how many objects the bucket lists. It lists each blob on the\n" +
		"volume that the bucket lacks or holds at another size, by its key. A\n" +
		"state_dir whose volume holds no sha256 directory holds no blob to copy.\n" +
		"\n" +
		"It asks the bucket once a second for up to a minute before it starts,\n" +
		"because a new pod's traffic is refused until its network policy admits it.\n" +
		"\n" +
		"It exits 0 where the bucket holds every blob on the volume, and 3 where it\n" +
		"lacks one that only a person can mend, such as a file that does not hash to\n" +
		"its name. It exits 1 where the store failed a put or a check, state_dir is\n" +
		"missing, the bucket did not answer, or it could not list either side, so a\n" +
		"later run may finish.",
	Example: "  ingestion blobs copy-to-bucket\n" +
		"  ingestion blobs copy-to-bucket --workers 8 --config /etc/ingestion/config.toml",
	Args: cobra.NoArgs,
	RunE: runBlobsCopyToBucket,
}

func init() {
	goclikit.AsNamespace(blobsCmd)
	blobsUnpairedCmd.Flags().Bool("json", false, "Print the service's answer as JSON")
	blobsUnpairedCmd.Flags().String("api", "", "Call this server rather than the config file's api")
	addConfigFlag(blobsUnpairedCmd)
	blobsCopyToBucketCmd.Flags().Int("workers", 4, "Put this many blobs at once")
	addConfigFlag(blobsCopyToBucketCmd)
	blobsCmd.AddCommand(blobsUnpairedCmd, blobsCopyToBucketCmd)
	rootCmd.AddCommand(blobsCmd)
}

// copyProgressEvery is how often the copy prints how far it has come.
const copyProgressEvery = 10 * time.Second

// bucketFirstAnswerWait is how long the copy asks the bucket before it gives
// up, and bucketAskTimeout bounds each ask, so one hung ask spends little of
// the wait.
const (
	bucketFirstAnswerWait = time.Minute
	bucketAskTimeout      = 5 * time.Second
)

// waitForBucket asks bucket once a second until it answers, for up to
// bucketFirstAnswerWait, and answers the last refusal past that.
func waitForBucket(ctx context.Context, bucket *blobbucket.Bucket) error {
	deadline := time.Now().Add(bucketFirstAnswerWait)
	for {
		ask, cancel := context.WithTimeout(ctx, bucketAskTimeout)
		err := bucket.Answers(ask)
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w, asked for %s", err, bucketFirstAnswerWait)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func runBlobsCopyToBucket(cmd *cobra.Command, _ []string) error {
	path := configPath(cmd)
	cfg, err := readConfig(path)
	if err != nil {
		return err
	}
	name := cfg.Serve.Blobs.Bucket
	if name == "" {
		return fmt.Errorf("%s names no bucket to copy into: set [serve.blobs] bucket", path)
	}
	workers, _ := cmd.Flags().GetInt("workers")
	if workers < 1 {
		return fmt.Errorf("--workers is how many blobs to put at once, at least 1, not %d", workers)
	}
	if _, err := os.Stat(stateDir(cfg)); err != nil {
		return fmt.Errorf("the state_dir that %s names holds no volume to copy from: %w", path, err)
	}
	volume := blobVolume(cfg)
	ctx := cmd.Context()
	bucket, err := blobbucket.Open(ctx, name, slog.New(slog.NewTextHandler(cmd.ErrOrStderr(), nil)))
	if err != nil {
		return err
	}
	if err := waitForBucket(ctx, bucket); err != nil {
		return err
	}
	w := cmd.OutOrStdout()
	_, _ = fmt.Fprintf(w, "Copying the blobs on the volume %s into bucket %s, %d at once.\n", volume, name, workers)
	started := time.Now()
	printed := started
	report, err := landing.CopyToBucket(ctx, volume, bucket, workers, func(p landing.CopyProgress) {
		if p.Checked == 1 {
			_, _ = fmt.Fprintf(w, "The volume holds %d blobs, %s.\n", p.Blobs, byteSize(p.VolumeBytes))
		}
		if time.Since(printed) < copyProgressEvery && p.Checked < p.Blobs {
			return
		}
		printed = time.Now()
		_, _ = fmt.Fprintf(w, "Checked %d of %d: %d already in the bucket, %d copied (%s), in %s.\n",
			p.Checked, p.Blobs, p.Held, p.Copied, byteSize(p.CopiedBytes), time.Since(started).Round(time.Second))
	})
	if err != nil {
		return err
	}
	if report.VolumeBlobs == 0 {
		_, _ = fmt.Fprintln(w, "The volume holds 0 blobs.")
	}
	if n := len(report.NotBlobs); n > 0 {
		_, _ = fmt.Fprintf(w, "The volume holds %d files that are no blob, which the copy leaves:\n", n)
		for _, p := range report.NotBlobs {
			_, _ = fmt.Fprintf(w, "  %s\n", p)
		}
	}
	_, _ = fmt.Fprintf(w, "The bucket lists %d objects. %d blobs were in it already, and this run copied %d (%s).\n",
		report.BucketObjects, report.Held, report.Copied, byteSize(report.CopiedBytes))
	if report.Alike() && report.VolumeBlobs == 0 {
		_, _ = fmt.Fprintf(w, "The volume holds no blob that bucket %s lacks.\n", name)
		return nil
	}
	if report.Alike() {
		_, _ = fmt.Fprintf(w, "Every one of the volume's %d blobs is in bucket %s under its SHA-256.\n", report.VolumeBlobs, name)
		return nil
	}
	_, _ = fmt.Fprintf(w, "%d of the volume's %d blobs are not in bucket %s alike:\n", len(report.Differ), report.VolumeBlobs, name)
	for _, d := range report.Differ {
		_, _ = fmt.Fprintf(w, "  %s  %s\n", d.Key, d.Reason)
	}
	if n := report.StoreFailures(); n > 0 {
		return fmt.Errorf("the store failed %d of the %d blobs that are not in bucket %s alike, so a later copy may put them",
			n, len(report.Differ), name)
	}
	return fmt.Errorf("%d blobs on the volume are not in bucket %s alike: %w", len(report.Differ), name, errIssue)
}

func runBlobsUnpaired(cmd *cobra.Command, _ []string) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	api, _ := cmd.Flags().GetString("api")
	var answer server.UnpairedAnswer
	raw, err := getJSON(cmd.Context(), configPath(cmd), api, server.RouteBlobsUnpaired, server.RouteBlobsUnpaired.Target(), &answer)
	if err != nil {
		return err
	}
	w := cmd.OutOrStdout()
	if asJSON {
		if _, err := w.Write(raw); err != nil {
			return err
		}
	} else {
		writeUnpaired(w, answer)
	}
	if n := len(answer.Unrowed) + len(answer.Missing) + len(answer.Leftovers); n > 0 {
		return fmt.Errorf("%d unpaired: %d blobs with no row, %d rows with no bytes, %d leftover files: %w",
			n, len(answer.Unrowed), len(answer.Missing), len(answer.Leftovers), errIssue)
	}
	return nil
}

func writeUnpaired(w io.Writer, a server.UnpairedAnswer) {
	_, _ = printStripped(w, "Blobs: %d in the store, %d rows.\n", a.Files, a.Rows)
	if len(a.Unnamed) > 0 {
		var size int64
		for _, b := range a.Unnamed {
			size += b.SizeBytes
		}
		_, _ = printStripped(w, "\nRows that nothing names (%d, %s):\n", len(a.Unnamed), byteSize(size))
		for _, b := range a.Unnamed {
			_, _ = printStripped(w, "  %s  %s  %s  created %s\n", b.SHA256, b.MediaType, byteSize(b.SizeBytes), localTime(b.CreatedTS))
		}
	}
	if len(a.Unrowed)+len(a.Missing)+len(a.Leftovers) == 0 {
		_, _ = fmt.Fprintln(w, "Every blob has its row, and every row has its bytes.")
		return
	}
	if len(a.Unrowed) > 0 {
		_, _ = printStripped(w, "\nBlobs with no row (%d):\n", len(a.Unrowed))
		for _, f := range a.Unrowed {
			_, _ = printStripped(w, "  %s  %s  modified %s\n", *f.SHA256, byteSize(f.SizeBytes), localTime(f.ModifiedTS))
		}
	}
	if len(a.Missing) > 0 {
		_, _ = printStripped(w, "\nRows with no bytes (%d):\n", len(a.Missing))
		for _, b := range a.Missing {
			_, _ = printStripped(w, "  %s  %s  %s\n", b.SHA256, b.MediaType, byteSize(b.SizeBytes))
		}
	}
	if len(a.Leftovers) > 0 {
		_, _ = printStripped(w, "\nLeftover files (%d):\n", len(a.Leftovers))
		for _, f := range a.Leftovers {
			_, _ = printStripped(w, "  sha256/%s  %s  modified %s\n", *f.Path, byteSize(f.SizeBytes), localTime(f.ModifiedTS))
		}
	}
}
