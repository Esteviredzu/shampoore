package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

type ListOptions struct {
	Prefix     string
	StartAfter string
	MaxKeys    int
}

type ObjectMeta struct {
	Key      string
	Size     int64
	Modified int64
}

type Store interface {
	BucketExists(ctx context.Context, bucket string) (bool, error)
	MakeBucket(ctx context.Context, bucket string) error
	PutObject(ctx context.Context, bucket, key string, body []byte, contentType string) error
	GetObject(ctx context.Context, bucket, key string, limit int64) ([]byte, error)
	ListObjects(ctx context.Context, bucket string, opts ListOptions) ([]ObjectMeta, error)
	RemoveObjects(ctx context.Context, bucket string, keys []string) error
	CloseIdleConnections()
}

var ErrNotFound = errors.New("s3: object not found")

func IsMissing(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrNotFound) {
		return true
	}
	resp := minio.ToErrorResponse(err)
	return resp.Code == "NoSuchKey" || resp.StatusCode == http.StatusNotFound
}

type minioStore struct {
	client *minio.Client
	tr     http.RoundTripper
}

func (s *minioStore) BucketExists(ctx context.Context, bucket string) (bool, error) {
	return s.client.BucketExists(ctx, bucket)
}

func (s *minioStore) MakeBucket(ctx context.Context, bucket string) error {
	if err := s.client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
		resp := minio.ToErrorResponse(err)
		if resp.Code == "BucketAlreadyOwnedByYou" || resp.Code == "BucketAlreadyExists" {
			return nil
		}
		if exists, checkErr := s.client.BucketExists(ctx, bucket); checkErr == nil && exists {
			return nil
		}
		return err
	}
	return nil
}

func (s *minioStore) PutObject(ctx context.Context, bucket, key string, body []byte, contentType string) error {
	_, err := s.client.PutObject(ctx, bucket, key, newByteReader(body), int64(len(body)), minio.PutObjectOptions{
		ContentType: contentType,
	})
	return err
}

func (s *minioStore) GetObject(ctx context.Context, bucket, key string, limit int64) ([]byte, error) {
	obj, err := s.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		if IsMissing(err) {
			return nil, fmt.Errorf("%w: %v", ErrNotFound, err)
		}
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(obj, limit+1))
	closeErr := obj.Close()
	if readErr != nil {
		if IsMissing(readErr) {
			return nil, fmt.Errorf("%w: %v", ErrNotFound, readErr)
		}
		return nil, readErr
	}
	if closeErr != nil && !errors.Is(closeErr, io.EOF) {
		return data, closeErr
	}
	return data, nil
}

func (s *minioStore) ListObjects(ctx context.Context, bucket string, opts ListOptions) ([]ObjectMeta, error) {
	listOpts := minio.ListObjectsOptions{
		Prefix:    opts.Prefix,
		Recursive: true,
	}
	if opts.StartAfter != "" {
		listOpts.StartAfter = opts.StartAfter
	}
	if opts.MaxKeys > 0 {
		listOpts.MaxKeys = opts.MaxKeys
	}
	ch := s.client.ListObjects(ctx, bucket, listOpts)
	out := make([]ObjectMeta, 0, 16)
	for object := range ch {
		if object.Err != nil {
			return out, object.Err
		}
		out = append(out, ObjectMeta{
			Key:      object.Key,
			Size:     object.Size,
			Modified: object.LastModified.UnixNano(),
		})
	}
	return out, ctx.Err()
}

func (s *minioStore) RemoveObjects(ctx context.Context, bucket string, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	if len(keys) == 1 {
		return s.removeOne(ctx, bucket, keys[0])
	}
	objects := make(chan minio.ObjectInfo, len(keys))
	for _, key := range keys {
		objects <- minio.ObjectInfo{Key: key}
	}
	close(objects)

	var firstErr error
	failed := false
	for res := range s.client.RemoveObjects(ctx, bucket, objects, minio.RemoveObjectsOptions{}) {
		if res.Err == nil {
			continue
		}
		if IsMissing(res.Err) {
			continue
		}
		failed = true
		if firstErr == nil {
			firstErr = res.Err
		}
	}
	if failed {

		return s.removeOneByOne(ctx, bucket, keys)
	}
	return firstErr
}

func (s *minioStore) removeOneByOne(ctx context.Context, bucket string, keys []string) error {
	var firstErr error
	for _, key := range keys {
		if err := s.removeOne(ctx, bucket, key); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *minioStore) removeOne(ctx context.Context, bucket, key string) error {
	err := s.client.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{})
	if err == nil || IsMissing(err) {
		return nil
	}
	return err
}

func (s *minioStore) CloseIdleConnections() {
	if s == nil || s.tr == nil {
		return
	}
	if closer, ok := s.tr.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

type byteReader struct{ data []byte }

func newByteReader(data []byte) io.Reader { return &byteReader{data: data} }

func (r *byteReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func NewStore(cfg *Config, p Profile) (Store, error) {
	return newMinioStore(cfg, p)
}

type sharedStoreKey struct {
	endpoint   string
	access     string
	secret     string
	profile    string
	http2      bool
	lookup     string
	region     string
	headerMode string
}

var (
	sharedStoreMu sync.Mutex
	sharedStores  = map[sharedStoreKey]*minioStore{}
)

const maxSharedStores = 64

func newMinioStore(cfg *Config, p Profile) (*minioStore, error) {
	key := sharedStoreKey{
		endpoint:   strings.TrimSpace(cfg.Endpoint),
		access:     cfg.AccessKey,
		secret:     cfg.SecretKey,
		profile:    strings.TrimSpace(cfg.UTLSProfile),
		http2:      cfg.HTTP2,
		lookup:     string(cfg.BucketLookup),
		region:     strings.TrimSpace(cfg.Region),
		headerMode: string(cfg.HeaderMode),
	}
	sharedStoreMu.Lock()
	defer sharedStoreMu.Unlock()
	if store, ok := sharedStores[key]; ok && store != nil {
		return store, nil
	}
	if len(sharedStores) >= maxSharedStores {
		for k, old := range sharedStores {
			old.CloseIdleConnections()
			delete(sharedStores, k)
		}
	}
	store, err := newOwnMinioStore(cfg, p)
	if err != nil {
		return nil, err
	}
	sharedStores[key] = store
	return store, nil
}

func newOwnMinioStore(cfg *Config, p Profile) (*minioStore, error) {
	tr := NewS3Transport(cfg, p)
	opts := &minio.Options{
		Creds:     credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:    cfg.UseSSL,
		Transport: tr,
	}
	if cfg.Region != "" {
		opts.Region = cfg.Region
	}
	switch cfg.BucketLookup {
	case LookupPath:
		opts.BucketLookup = minio.BucketLookupPath
	case LookupVirtual:
		opts.BucketLookup = minio.BucketLookupDNS
	}
	cl, err := minio.New(cfg.Endpoint, opts)
	if err != nil {
		return nil, fmt.Errorf("s3: create client: %w", err)
	}
	return &minioStore{client: cl, tr: tr}, nil
}

func NewS3Transport(cfg *Config, p Profile) http.RoundTripper {
	sess := stealth.NewSession(stealth.SessionConfig{Profile: utlsdial.Profile(strings.TrimSpace(cfg.UTLSProfile))})
	var base http.RoundTripper
	if cfg.HTTP2 {
		tr := utlsdial.NewHTTPTransportFP(sess.Fingerprint())
		tr.DisableCompression = true
		base = tr
	} else {
		tr := utlsdial.NewHTTP1TransportFP(sess.Fingerprint())
		tr.DisableCompression = true
		base = tr
	}
	opts := stealth.SDKTransportOptions{
		DisableCompression:          true,
		SuppressUserAgentSubstrings: []string{"minio-go", "minio", "aws-sdk-go"},
	}

	if cfg.HeaderMode != HeaderModeBrowser {
		opts.UserAgent = sdkUserAgent(p)
		opts.SuppressHeaders = []string{"Sec-Fetch-Site", "Sec-Fetch-Mode", "Sec-Fetch-Dest", "Sec-CH-UA", "Sec-CH-UA-Mobile", "Sec-CH-UA-Platform", "Sec-Fetch-User", "Upgrade-Insecure-Requests"}
	} else {
		opts.UserAgent = sess.Meta().UserAgent
	}
	return sess.SDKTransport(base, opts)
}

func sdkUserAgent(Profile) string { return "s3client/1.0" }
