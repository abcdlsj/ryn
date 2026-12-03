package session

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/abcdlsj/ryn"
)

const fileStoreVersion = 1

// MemoryStore is a concurrency-safe in-memory ryn.SessionStore.
type MemoryStore struct {
	mu      sync.RWMutex
	records map[string]ryn.SessionRecord
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		records: make(map[string]ryn.SessionRecord),
	}
}

func (s *MemoryStore) Get(key string) (*ryn.SessionRecord, bool, error) {
	if strings.TrimSpace(key) == "" {
		return nil, false, nil
	}
	s.mu.RLock()
	rec, ok := s.records[key]
	s.mu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	cp := rec
	return &cp, true, nil
}

func (s *MemoryStore) Put(key string, rec ryn.SessionRecord) error {
	if strings.TrimSpace(key) == "" {
		return ryn.NewError(ryn.ErrInvalidConfig, "", "session_store", "session key is required")
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now().UTC()
	}
	s.mu.Lock()
	s.records[key] = rec
	s.mu.Unlock()
	return nil
}

func (s *MemoryStore) Delete(key string) error {
	if strings.TrimSpace(key) == "" {
		return nil
	}
	s.mu.Lock()
	delete(s.records, key)
	s.mu.Unlock()
	return nil
}

type filePayload struct {
	Version  int                          `json:"version"`
	Sessions map[string]ryn.SessionRecord `json:"sessions"`
}

// FileStore is a concurrency-safe JSON file-backed ryn.SessionStore that writes
// atomically via temporary file + rename with 0600 permissions.
type FileStore struct {
	mu   sync.Mutex
	path string
}

// NewFileStore constructs a FileStore persisting session records at path.
func NewFileStore(path string) (*FileStore, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return nil, ryn.NewError(ryn.ErrInvalidConfig, "", "session_store", "file store path is required")
	}
	return &FileStore{
		path: filepath.Clean(trimmed),
	}, nil
}

// Path returns the backing JSON file path.
func (s *FileStore) Path() string {
	return s.path
}

func (s *FileStore) Get(key string) (*ryn.SessionRecord, bool, error) {
	if strings.TrimSpace(key) == "" {
		return nil, false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	doc, err := s.loadLocked()
	if err != nil {
		return nil, false, err
	}
	rec, ok := doc.Sessions[key]
	if !ok {
		return nil, false, nil
	}
	cp := rec
	return &cp, true, nil
}

func (s *FileStore) Put(key string, rec ryn.SessionRecord) error {
	if strings.TrimSpace(key) == "" {
		return ryn.NewError(ryn.ErrInvalidConfig, "", "session_store", "session key is required")
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now().UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	doc, err := s.loadLocked()
	if err != nil {
		return err
	}
	doc.Sessions[key] = rec
	return s.saveLocked(doc)
}

func (s *FileStore) Delete(key string) error {
	if strings.TrimSpace(key) == "" {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	doc, err := s.loadLocked()
	if err != nil {
		return err
	}
	if _, ok := doc.Sessions[key]; !ok {
		return nil
	}
	delete(doc.Sessions, key)
	return s.saveLocked(doc)
}

func (s *FileStore) loadLocked() (filePayload, error) {
	doc := filePayload{
		Version:  fileStoreVersion,
		Sessions: make(map[string]ryn.SessionRecord),
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return doc, nil
		}
		return doc, fmt.Errorf("session: read store %q: %w", s.path, err)
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return doc, nil
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return doc, fmt.Errorf("session: decode store %q: %w", s.path, err)
	}
	if doc.Version == 0 {
		doc.Version = fileStoreVersion
	}
	if doc.Sessions == nil {
		doc.Sessions = make(map[string]ryn.SessionRecord)
	}
	return doc, nil
}

func (s *FileStore) saveLocked(doc filePayload) error {
	dir := filepath.Dir(s.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("session: mkdir %q: %w", dir, err)
		}
	}

	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("session: encode store: %w", err)
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(dir, ".ryn-session-*")
	if err != nil {
		return fmt.Errorf("session: create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("session: chmod temp file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("session: write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("session: sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("session: close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return fmt.Errorf("session: rename temp file: %w", err)
	}
	cleanup = false
	return nil
}
