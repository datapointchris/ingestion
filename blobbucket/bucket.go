// Package blobbucket keeps ingestion's blobs in an S3 bucket, through
// aws-sdk-go-v2, under the key that landing.BucketKey names. Each put names
// the bytes' SHA-256, so the store refuses other bytes and keeps that
// checksum beside the object, where HeadObject reads it back.
//
// The client reads its endpoint, region, key and CA bundle from the AWS_*
// environment, as every AWS SDK does. It keeps the SDK's default checksums and
// addresses the bucket by path, because the store answers at one host and a
// name per bucket resolves nowhere.
package blobbucket

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/logging"

	"github.com/datapointchris/ingestion/landing"
)

// Bucket is one S3 bucket that keeps blobs under their SHA-256.
type Bucket struct {
	client *s3.Client
	name   string
}

// Open is the bucket named name, reached through the AWS_* environment. The
// SDK's own log lines go to log at debug and warn.
func Open(ctx context.Context, name string, log *slog.Logger) (*Bucket, error) {
	if name == "" {
		return nil, errors.New("a blob bucket needs a name")
	}
	if log == nil {
		log = slog.Default()
	}
	cfg, err := config.LoadDefaultConfig(ctx, config.WithLogger(logging.LoggerFunc(func(c logging.Classification, format string, v ...any) {
		level := slog.LevelDebug
		if c == logging.Warn {
			level = slog.LevelWarn
		}
		log.Log(ctx, level, fmt.Sprintf(format, v...), "bucket", name)
	})))
	if err != nil {
		return nil, fmt.Errorf("read the S3 settings from the environment: %w", err)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = true })
	return &Bucket{client: client, name: name}, nil
}

// Name is the bucket's name.
func (b *Bucket) Name() string { return b.name }

// Answers asks the store whether it holds the bucket, through one HeadBucket
// with no retry, and answers why not. A caller that asks again spends none of
// the client's retry quota, which the puts after it draw on.
func (b *Bucket) Answers(ctx context.Context) error {
	once := func(o *s3.Options) { o.RetryMaxAttempts = 1 }
	if _, err := b.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(b.name)}, once); err != nil {
		return fmt.Errorf("reach bucket %s: %w", b.name, err)
	}
	return nil
}

// Put keeps size bytes of body as sum's object. It names sum as the bytes'
// SHA-256, and answers landing.ErrDigestMismatch where the store read other
// bytes.
func (b *Bucket) Put(ctx context.Context, sum string, body io.ReadSeeker, size int64) error {
	checksum, err := base64OfHex(sum)
	if err != nil {
		return err
	}
	_, err = b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(b.name), Key: aws.String(landing.BucketKey(sum)), Body: body,
		ContentLength: aws.Int64(size), ChecksumSHA256: aws.String(checksum),
	})
	var api smithy.APIError
	if errors.As(err, &api) && (api.ErrorCode() == "InvalidDigest" || api.ErrorCode() == "BadDigest") {
		return fmt.Errorf("%w: bucket %s refused %s: %s", landing.ErrDigestMismatch, b.name, sum, api.ErrorMessage())
	}
	if err != nil {
		return fmt.Errorf("put %s in bucket %s: %w", landing.BucketKey(sum), b.name, err)
	}
	return nil
}

// Get reads sum's bytes from offset on, and answers how many the body holds.
// It answers landing.ErrNotInBucket where the bucket holds no such object.
func (b *Bucket) Get(ctx context.Context, sum string, offset int64) (io.ReadCloser, int64, error) {
	in := &s3.GetObjectInput{Bucket: aws.String(b.name), Key: aws.String(landing.BucketKey(sum))}
	if offset > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-", offset))
	}
	out, err := b.client.GetObject(ctx, in)
	if notFound(err) {
		return nil, 0, fmt.Errorf("%s in bucket %s: %w", landing.BucketKey(sum), b.name, landing.ErrNotInBucket)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("get %s from bucket %s: %w", landing.BucketKey(sum), b.name, err)
	}
	return out.Body, aws.ToInt64(out.ContentLength), nil
}

// Objects lists every object whose key starts with landing.BucketKeyPrefix.
func (b *Bucket) Objects(ctx context.Context) ([]landing.BucketObject, error) {
	var out []landing.BucketObject
	pages := s3.NewListObjectsV2Paginator(b.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(b.name), Prefix: aws.String(landing.BucketKeyPrefix),
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list bucket %s: %w", b.name, err)
		}
		for _, o := range page.Contents {
			out = append(out, landing.BucketObject{
				Key: aws.ToString(o.Key), Size: aws.ToInt64(o.Size), Modified: aws.ToTime(o.LastModified),
			})
		}
	}
	return out, nil
}

// Verified answers the SHA-256, in hex, that the bucket checked when it kept
// sum's object, and empty where it kept none. It answers
// landing.ErrNotInBucket where the bucket holds no such object.
func (b *Bucket) Verified(ctx context.Context, sum string) (string, error) {
	out, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(b.name), Key: aws.String(landing.BucketKey(sum)), ChecksumMode: types.ChecksumModeEnabled,
	})
	if notFound(err) {
		return "", fmt.Errorf("%s in bucket %s: %w", landing.BucketKey(sum), b.name, landing.ErrNotInBucket)
	}
	if err != nil {
		return "", fmt.Errorf("head %s in bucket %s: %w", landing.BucketKey(sum), b.name, err)
	}
	raw, err := base64.StdEncoding.DecodeString(aws.ToString(out.ChecksumSHA256))
	if err != nil || len(raw) == 0 {
		return "", nil
	}
	return hex.EncodeToString(raw), nil
}

func notFound(err error) bool {
	var missing *types.NoSuchKey
	var none *types.NotFound
	return errors.As(err, &missing) || errors.As(err, &none)
}

func base64OfHex(sum string) (string, error) {
	if err := landing.CheckSHA256(sum); err != nil {
		return "", err
	}
	raw, _ := hex.DecodeString(sum)
	return base64.StdEncoding.EncodeToString(raw), nil
}
