package silo

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/provider/s3"
)

type fakeStore struct {
	mu       sync.Mutex
	bucket   string
	objects  map[string][]byte
	modified map[string]time.Time
	history  []string

	createCalls []string
	makeErr     error
	putErr      error
	listErr     error
	listCalls   int
	putCalls    int
	getCalls    int
	removeCalls int
	closeCalls  int
	hold        <-chan struct{}
}

func newFakeStore(bucket string) *fakeStore {
	return &fakeStore{
		bucket:   bucket,
		objects:  make(map[string][]byte),
		modified: make(map[string]time.Time),
	}
}

func (s *fakeStore) BucketExists(_ context.Context, bucket string) (bool, error) {
	return bucket == s.bucket, nil
}

func (s *fakeStore) MakeBucket(_ context.Context, bucket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createCalls = append(s.createCalls, bucket)
	if s.makeErr != nil {
		return s.makeErr
	}
	if bucket != s.bucket {
		return errors.New("access denied")
	}
	return nil
}

func (s *fakeStore) PutObject(ctx context.Context, bucket, key string, body []byte, _ string) error {
	s.mu.Lock()
	hold := s.hold
	s.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.putCalls++
	if s.putErr != nil {
		return s.putErr
	}
	if bucket != s.bucket {
		return errors.New("no such bucket")
	}
	s.objects[key] = append([]byte(nil), body...)
	s.modified[key] = time.Now()
	s.history = append(s.history, key)
	return nil
}

func (s *fakeStore) GetObject(_ context.Context, bucket, key string, limit int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if bucket != s.bucket {
		return nil, errors.New("no such bucket")
	}
	data, ok := s.objects[key]
	if !ok {
		return nil, s3.ErrNotFound
	}
	if limit > 0 && int64(len(data)) > limit {
		return append([]byte(nil), data[:limit]...), nil
	}
	return append([]byte(nil), data...), nil
}

func (s *fakeStore) ListObjects(_ context.Context, bucket string, opts s3.ListOptions) ([]s3.ObjectMeta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	if bucket != s.bucket {
		return nil, errors.New("no such bucket")
	}
	keys := make([]string, 0, len(s.objects))
	for key := range s.objects {
		if opts.Prefix != "" && !strings.HasPrefix(key, opts.Prefix) {
			continue
		}
		if opts.StartAfter != "" && key <= opts.StartAfter {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]s3.ObjectMeta, 0, len(keys))
	for _, key := range keys {
		out = append(out, s3.ObjectMeta{
			Key:      key,
			Size:     int64(len(s.objects[key])),
			Modified: s.modified[key].UnixNano(),
		})
	}
	return out, s.listErr
}

func (s *fakeStore) RemoveObjects(_ context.Context, bucket string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if bucket != s.bucket {
		return errors.New("no such bucket")
	}
	for _, key := range keys {
		s.removeCalls++
		delete(s.objects, key)
		delete(s.modified, key)
	}
	return nil
}

func (s *fakeStore) CloseIdleConnections() {
	s.mu.Lock()
	s.closeCalls++
	s.mu.Unlock()
}

func (s *fakeStore) putObject(key string, data []byte, modified time.Time) {
	s.mu.Lock()
	s.objects[key] = append([]byte(nil), data...)
	s.modified[key] = modified
	s.mu.Unlock()
}

func (s *fakeStore) hasObject(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[key]
	return ok
}

func (s *fakeStore) object(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), data...), true
}

func (s *fakeStore) hasPrefix(prefix string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key := range s.objects {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func (s *fakeStore) recorded(prefix string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range s.history {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func (s *fakeStore) listCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listCalls
}

func (s *fakeStore) deleteCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.removeCalls
}

var _ s3.Store = (*fakeStore)(nil)
