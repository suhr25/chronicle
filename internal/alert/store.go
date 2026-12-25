package alert

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const rulesFileName = "rules.json"

type persistedRules struct {
	Rules []Rule `json:"rules"`
}

// Store is a thread-safe rule collection with optional JSON persistence.
type Store struct {
	mu      sync.RWMutex
	rules   map[string]Rule
	path    string
	now     func() time.Time
	persist bool
}

// OpenStore loads rules from dataDir/rules.json when dataDir is set.
// An empty dataDir keeps the store in memory.
func OpenStore(dataDir string) (*Store, error) {
	s := &Store{
		rules: make(map[string]Rule),
		now:   time.Now,
	}
	if dataDir == "" {
		return s, nil
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create alert data dir: %w", err)
	}
	s.path = filepath.Join(dataDir, rulesFileName)
	s.persist = true
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

// NewMemoryStore returns an in-memory store for tests.
func NewMemoryStore() *Store {
	s, _ := OpenStore("")
	return s
}

// Create validates and inserts rule, assigning an ID and timestamps.
func (s *Store) Create(rule Rule) (Rule, error) {
	if s == nil {
		return Rule{}, ErrNilStore
	}
	rule.Normalize()
	if rule.Cooldown == 0 {
		rule.Cooldown = defaultCooldown
	}
	if err := rule.Validate(); err != nil {
		return Rule{}, err
	}
	id, err := newID()
	if err != nil {
		return Rule{}, err
	}
	now := s.now()
	rule.ID = id
	rule.CreatedAt = now.UTC()
	rule.UpdatedAt = now.UTC()
	rule.Labels = cloneLabels(rule.Labels)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules[rule.ID] = rule.Clone()
	if err := s.saveLocked(); err != nil {
		delete(s.rules, rule.ID)
		return Rule{}, err
	}
	return rule.Clone(), nil
}

// Get returns the rule with id.
func (s *Store) Get(id string) (Rule, error) {
	if s == nil {
		return Rule{}, ErrNilStore
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rule, ok := s.rules[id]
	if !ok {
		return Rule{}, ErrNotFound
	}
	return rule.Clone(), nil
}

// List returns all rules ordered by creation time then ID.
func (s *Store) List() []Rule {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Rule, 0, len(s.rules))
	for _, rule := range s.rules {
		out = append(out, rule.Clone())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out
}

// Update replaces the rule with id. An empty WebhookSecret keeps the stored secret.
func (s *Store) Update(id string, rule Rule) (Rule, error) {
	if s == nil {
		return Rule{}, ErrNilStore
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, ok := s.rules[id]
	if !ok {
		return Rule{}, ErrNotFound
	}
	if rule.WebhookSecret == "" {
		rule.WebhookSecret = existing.WebhookSecret
	}
	rule.Normalize()
	if rule.Cooldown == 0 {
		rule.Cooldown = defaultCooldown
	}
	if err := rule.Validate(); err != nil {
		return Rule{}, err
	}
	rule.ID = existing.ID
	rule.CreatedAt = existing.CreatedAt
	rule.UpdatedAt = s.now().UTC()
	rule.Labels = cloneLabels(rule.Labels)
	s.rules[id] = rule.Clone()
	if err := s.saveLocked(); err != nil {
		s.rules[id] = existing
		return Rule{}, err
	}
	return rule.Clone(), nil
}

// Delete removes the rule with id.
func (s *Store) Delete(id string) error {
	if s == nil {
		return ErrNilStore
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, ok := s.rules[id]
	if !ok {
		return ErrNotFound
	}
	delete(s.rules, id)
	if err := s.saveLocked(); err != nil {
		s.rules[id] = existing
		return err
	}
	return nil
}

// Len returns the number of stored rules.
func (s *Store) Len() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.rules)
}

func (s *Store) load() error {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read alert rules: %w", err)
	}
	if len(data) == 0 {
		return nil
	}
	var payload persistedRules
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("parse alert rules: %w", err)
	}
	for _, rule := range payload.Rules {
		rule.Normalize()
		if rule.ID == "" {
			continue
		}
		s.rules[rule.ID] = rule.Clone()
	}
	return nil
}

func (s *Store) saveLocked() error {
	if !s.persist {
		return nil
	}
	rules := make([]Rule, 0, len(s.rules))
	for _, rule := range s.rules {
		rules = append(rules, rule.Clone())
	}
	sort.Slice(rules, func(i, j int) bool {
		return rules[i].ID < rules[j].ID
	})
	data, err := json.MarshalIndent(persistedRules{Rules: rules}, "", "  ")
	if err != nil {
		return fmt.Errorf("encode alert rules: %w", err)
	}
	data = append(data, '\n')
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, "rules-*.json.tmp")
	if err != nil {
		return fmt.Errorf("create alert rules temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write alert rules: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync alert rules: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close alert rules temp file: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("replace alert rules: %w", err)
	}
	return nil
}

func newID() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate alert rule id: %w", err)
	}
	return hex.EncodeToString(buf[:]), nil
}
