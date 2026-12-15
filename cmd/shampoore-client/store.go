package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type subscriptionRecord struct {
	Name      string    `json:"name"`
	Source    string    `json:"source,omitempty"`
	Link      string    `json:"link"`
	UpdatedAt time.Time `json:"updated_at"`
}

type storeFile struct {
	Version       int                  `json:"version"`
	Default       string               `json:"default,omitempty"`
	Subscriptions []subscriptionRecord `json:"subscriptions,omitempty"`
}

const (
	storeVersion    = 1
	storeDirMode    = 0o700
	storeFileMode   = 0o600
	subscriptionMax = 64
)

var errNoSubscriptions = errors.New("no subscriptions saved yet; use \"subscriptions add <url|shampoore://...>\"")

type subscriptionStore struct {
	path string
	file storeFile
}

func loadStore(path string) (*subscriptionStore, error) {
	st := &subscriptionStore{path: path, file: storeFile{Version: storeVersion}}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return st, nil
		}
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return st, nil
	}
	if err := json.Unmarshal(data, &st.file); err != nil {

		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if st.file.Version == 0 {
		st.file.Version = storeVersion
	}
	st.file.Subscriptions = sanitizeRecords(st.file.Subscriptions)

	if st.file.Default != "" {
		if _, ok := st.find(st.file.Default); !ok {
			st.file.Default = ""
		}
	}
	return st, nil
}

func sanitizeRecords(in []subscriptionRecord) []subscriptionRecord {
	out := make([]subscriptionRecord, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, rec := range in {
		rec.Name = strings.TrimSpace(rec.Name)
		rec.Link = strings.TrimSpace(rec.Link)
		rec.Source = strings.TrimSpace(rec.Source)
		if rec.Name == "" || rec.Link == "" || seen[rec.Name] {
			continue
		}
		seen[rec.Name] = true
		out = append(out, rec)
	}
	return out
}

func (s *subscriptionStore) save() error {
	s.file.Version = storeVersion
	s.file.Subscriptions = sanitizeRecords(s.file.Subscriptions)
	sort.SliceStable(s.file.Subscriptions, func(i, j int) bool {
		return s.file.Subscriptions[i].Name < s.file.Subscriptions[j].Name
	})
	data, err := json.MarshalIndent(s.file, "", "  ")
	if err != nil {
		return fmt.Errorf("encode subscriptions: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, storeDirMode); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".subscriptions-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write subscriptions: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync subscriptions: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close subscriptions: %w", err)
	}
	if err := os.Chmod(tmpName, storeFileMode); err != nil {
		return fmt.Errorf("chmod subscriptions: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("replace %s: %w", s.path, err)
	}
	return nil
}

func (s *subscriptionStore) list() []subscriptionRecord {
	out := append([]subscriptionRecord(nil), s.file.Subscriptions...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *subscriptionStore) find(name string) (subscriptionRecord, bool) {
	name = strings.TrimSpace(name)
	for _, rec := range s.file.Subscriptions {
		if rec.Name == name {
			return rec, true
		}
	}
	return subscriptionRecord{}, false
}

func (s *subscriptionStore) upsert(rec subscriptionRecord) (replaced bool) {
	rec.Name = strings.TrimSpace(rec.Name)
	rec.Link = strings.TrimSpace(rec.Link)
	rec.Source = strings.TrimSpace(rec.Source)
	rec.UpdatedAt = time.Now().UTC()
	for i := range s.file.Subscriptions {
		if s.file.Subscriptions[i].Name == rec.Name {
			s.file.Subscriptions[i] = rec
			return true
		}
	}
	if len(s.file.Subscriptions) >= subscriptionMax {

		s.file.Subscriptions = s.file.Subscriptions[:subscriptionMax-1]
	}
	s.file.Subscriptions = append(s.file.Subscriptions, rec)
	return false
}

func (s *subscriptionStore) remove(name string) bool {
	name = strings.TrimSpace(name)
	for i := range s.file.Subscriptions {
		if s.file.Subscriptions[i].Name == name {
			s.file.Subscriptions = append(s.file.Subscriptions[:i], s.file.Subscriptions[i+1:]...)
			if s.file.Default == name {
				s.file.Default = ""
			}
			return true
		}
	}
	return false
}

func (s *subscriptionStore) setDefault(name string) bool {
	name = strings.TrimSpace(name)
	if _, ok := s.find(name); !ok {
		return false
	}
	s.file.Default = name
	return true
}

func (s *subscriptionStore) defaultRecord() (subscriptionRecord, bool) {
	if s.file.Default == "" {
		return subscriptionRecord{}, false
	}
	return s.find(s.file.Default)
}
