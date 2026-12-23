package s3

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"
)

type memStore struct {
	mu       sync.Mutex
	bucket   string
	objects  map[string][]byte
	modified map[string]time.Time
	history  []string

	createCalls []string
	putCalls    int
	getCalls    int
	listCalls   int
	removeCalls int
	closeCalls  int
	removed     []string

	MakeErr error

	ListErr error

	PutErr error

	Hold <-chan struct{}
}

func newMemStore(bucket string) *memStore {
	return &memStore{
		bucket:   bucket,
		objects:  make(map[string][]byte),
		modified: make(map[string]time.Time),
	}
}

func (s *memStore) BucketExists(_ context.Context, bucket string) (bool, error) {
	return bucket == s.bucket, nil
}

func (s *memStore) MakeBucket(_ context.Context, bucket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createCalls = append(s.createCalls, bucket)
	if s.MakeErr != nil {
		return s.MakeErr
	}
	if bucket != s.bucket {
		return errors.New("access denied")
	}
	return nil
}

func (s *memStore) PutObject(ctx context.Context, bucket, key string, body []byte, _ string) error {
	if s.Hold != nil {
		select {
		case <-s.Hold:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.putCalls++
	if s.PutErr != nil {
		return s.PutErr
	}
	if bucket != s.bucket {
		return errors.New("no such bucket")
	}
	s.objects[key] = append([]byte(nil), body...)
	s.modified[key] = time.Now()
	s.history = append(s.history, key)
	return nil
}

func (s *memStore) GetObject(_ context.Context, bucket, key string, limit int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if bucket != s.bucket {
		return nil, errors.New("no such bucket")
	}
	data, ok := s.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	if limit > 0 && int64(len(data)) > limit {
		return append([]byte(nil), data[:limit]...), nil
	}
	return append([]byte(nil), data...), nil
}

func (s *memStore) ListObjects(_ context.Context, bucket string, opts ListOptions) ([]ObjectMeta, error) {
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
	out := make([]ObjectMeta, 0, len(keys))
	for _, key := range keys {
		out = append(out, ObjectMeta{
			Key:      key,
			Size:     int64(len(s.objects[key])),
			Modified: s.modified[key].UnixNano(),
		})
	}
	return out, s.ListErr
}

func (s *memStore) RemoveObjects(_ context.Context, bucket string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if bucket != s.bucket {
		return errors.New("no such bucket")
	}
	for _, key := range keys {
		s.removeCalls++
		s.removed = append(s.removed, key)
		delete(s.objects, key)
		delete(s.modified, key)
	}
	return nil
}

func (s *memStore) CloseIdleConnections() {
	s.mu.Lock()
	s.closeCalls++
	s.mu.Unlock()
}

func (s *memStore) Put(key string, data []byte, modified time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = append([]byte(nil), data...)
	s.modified[key] = modified
}

func (s *memStore) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, key)
	delete(s.modified, key)
}

func (s *memStore) Has(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[key]
	return ok
}

func (s *memStore) Object(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), data...), true
}

func (s *memStore) HasPrefix(prefix string) bool { return s.Count(prefix) > 0 }

func (s *memStore) Count(prefix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for key := range s.objects {
		if strings.HasPrefix(key, prefix) {
			n++
		}
	}
	return n
}

func (s *memStore) Keys(prefix string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.objects))
	for key := range s.objects {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	sort.Strings(out)
	return out
}

func (s *memStore) TotalBytes(prefix string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var total int64
	for key, data := range s.objects {
		if strings.HasPrefix(key, prefix) {
			total += int64(len(data))
		}
	}
	return total
}

func (s *memStore) Recorded(prefix string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range s.history {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func (s *memStore) Created() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.createCalls...)
}

func (s *memStore) Removed() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.removed...)
}

func (s *memStore) Calls() (put, get, list, remove, closeCalls int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putCalls, s.getCalls, s.listCalls, s.removeCalls, s.closeCalls
}

func (s *memStore) SetMakeErr(err error) {
	s.mu.Lock()
	s.MakeErr = err
	s.mu.Unlock()
}

func (s *memStore) SetListErr(err error) {
	s.mu.Lock()
	s.ListErr = err
	s.mu.Unlock()
}

func (s *memStore) SetPutErr(err error) {
	s.mu.Lock()
	s.PutErr = err
	s.mu.Unlock()
}

func (s *memStore) SetHold(ch <-chan struct{}) {
	s.mu.Lock()
	s.Hold = ch
	s.mu.Unlock()
}

var _ Store = (*memStore)(nil)
