package store

import (
	"fmt"
	"os"
	"sync"
	"time"

	"logkv-store/pkg/config"
	"go.uber.org/zap"
)

// Store represents a Bitcask-like append-only log key-value store
type Store struct {
	mu             sync.RWMutex
	basePath       string
	segmentManager *SegmentManager
	hashTable      *HashTable
	logger         *zap.Logger
	segmentLogger  *SegmentLogger
}

// New creates a new Bitcask-like store
func New(logger *zap.Logger, config *config.Config) (*Store, error) {
	dataDir := config.DataDir
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		logger.Warn("Could not create data directory", zap.String("path", dataDir), zap.Error(err))
	}

	// Enable visual logging (set to false to disable)
	enableVisualLogging := true

	store := &Store{
		basePath:      dataDir,
		hashTable:     NewHashTable(),
		logger:        logger,
		segmentLogger: NewSegmentLogger(dataDir, enableVisualLogging),
	}

	// Initialize segment manager
	segmentManager, err := NewSegmentManager(dataDir)
	if err != nil {
		logger.Warn("Could not initialize segment manager", zap.String("path", dataDir), zap.Error(err))
		// Proceed without segment manager
		return store, nil
	}
	store.segmentManager = segmentManager

	// Load existing data from segments
	if err := store.loadFromSegments(); err != nil {
		logger.Error("Could not load data from segments", zap.String("path", dataDir), zap.Error(err))
		// End the store initialization if loading fails
		return nil, err
	}

	// Generate visual logs for existing segments (retroactive logging)
	if enableVisualLogging {
		logger.Info("Generating visual logs for existing segments")
		if err := store.generateVisualLogsForExistingSegments(); err != nil {
			logger.Warn("Could not generate visual logs", zap.Error(err))
			// Non-fatal error, continue
		}
	}

	return store, nil
}

// loadFromSegments rebuilds the HashTable index from all segment files on startup.
// This is the critical recovery mechanism - it scans every entry in every segment
// and builds an in-memory index pointing to the latest version of each key.
func (s *Store) loadFromSegments() error {
	if s.segmentManager == nil {
		s.logger.Error("Segment manager is not initialized; cannot load segments")
		return fmt.Errorf("segment manager is not initialized")
	}

	segmentIDs := s.segmentManager.GetSegmentIDs()

	for _, segmentID := range segmentIDs {
		segment, exists := s.segmentManager.GetSegment(segmentID)
		if !exists {
			continue
		}

		// Scan all entries and update HashTable with their locations
		if err := s.loadSegmentIntoKeyDir(segment); err != nil {
			s.logger.Error("Failed to load segment", zap.Int("segmentID", segmentID), zap.Error(err))
			return fmt.Errorf("failed to load segment %d: %w", segmentID, err)
		}
	}

	return nil
}

// loadSegmentIntoKeyDir scans a segment file sequentially and updates the HashTable.
// Later entries for the same key will overwrite earlier ones, ensuring the HashTable
// always points to the most recent value. Tombstones remove keys from the HashTable.
func (s *Store) loadSegmentIntoKeyDir(segment *Segment) error {
	pos := int64(0)
	segmentSize := segment.Size()

	for pos < segmentSize {
		entry, err := segment.Read(pos)
		if err != nil {
			return fmt.Errorf("failed to read entry at position %d: %w", pos, err)
		}

		key := string(entry.Key)

		if !entry.IsTombstone() {
			// Update HashTable with this entry's location
			// If key already exists, this overwrites the old location
			s.hashTable.Put(key, segment.ID(), pos, entry.ValueSize, entry.Timestamp)
		} else {
			// Tombstone marks key as deleted
			s.hashTable.Delete(key)
		}

		pos += int64(entry.Size())
	}

	return nil
}

// Get retrieves a value by key
func (s *Store) Get(key string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, exists := s.hashTable.Get(key)
	if !exists {
		return "", ErrKeyNotFound
	}

	// Read the entry from the segment
	logEntry, err := s.segmentManager.Read(entry.FileID, entry.ValuePos)
	if err != nil {
		return "", fmt.Errorf("failed to read entry: %w", err)
	}

	return string(logEntry.Value), nil
}

// Set stores a key-value pair in the store.
// The entry is appended to the active segment and the hash table is updated.
func (s *Store) Set(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.segmentManager == nil {
		return fmt.Errorf("store not properly initialized")
	}

	// Create entry
	entry := &Entry{
		Timestamp: uint32(time.Now().Unix()),
		KeySize:   uint32(len(key)),
		ValueSize: uint32(len(value)),
		Key:       []byte(key),
		Value:     []byte(value),
	}

	// Append to active segment
	segmentID, offset, err := s.segmentManager.Append(entry)
	if err != nil {
		return fmt.Errorf("failed to append entry: %w", err)
	}

	// Update HashTable
	s.hashTable.Put(key, segmentID, offset, entry.ValueSize, entry.Timestamp)

	// Log the entry for visual inspection
	s.segmentLogger.LogEntry(segmentID, offset, entry)

	return nil
}

// Delete removes a key by appending a tombstone entry to the log.
// The tombstone marks the key as deleted without physically removing old data.
// Old data is reclaimed during compaction.
func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.segmentManager == nil {
		return fmt.Errorf("store not properly initialized")
	}

	// Check if key exists
	_, exists := s.hashTable.Get(key)
	if !exists {
		return ErrKeyNotFound
	}

	// Create tombstone entry
	tombstoneEntry := &Entry{
		Timestamp: uint32(time.Now().Unix()),
		KeySize:   uint32(len(key)),
		ValueSize: 0, // Zero value size indicates tombstone
		Key:       []byte(key),
		Value:     nil,
	}

	// Append tombstone to active segment
	segmentID, offset, err := s.segmentManager.Append(tombstoneEntry)
	if err != nil {
		return fmt.Errorf("failed to append tombstone: %w", err)
	}

	// Remove from HashTable
	s.hashTable.Delete(key)

	// Log the tombstone entry
	s.segmentLogger.LogEntry(segmentID, offset, tombstoneEntry)

	return nil
}

// List returns all keys
func (s *Store) List() ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.hashTable.List(), nil
}

type Stats struct {
	TotalKeys int
	TotalSize int64
	Segments  int
}

// Stats returns database statistics
func (s *Store) Stats() (Stats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	totalKeys, totalSize := s.hashTable.Stats()

	// Count segments
	segmentCount := 0
	if s.segmentManager != nil {
		segmentCount = len(s.segmentManager.GetSegmentIDs())
	}

	return Stats{
		TotalKeys: totalKeys,
		TotalSize: totalSize,
		Segments:  segmentCount,
	}, nil
}

// RegenerateVisualLogs regenerates visual logs for all existing segments
func (s *Store) RegenerateVisualLogs() error {
	return s.generateVisualLogsForExistingSegments()
}

// generateVisualLogsForExistingSegments creates visual logs for segments that already exist
func (s *Store) generateVisualLogsForExistingSegments() error {
	if s.segmentManager == nil {
		return fmt.Errorf("segment manager not initialized")
	}

	segmentIDs := s.segmentManager.GetSegmentIDs()

	for _, segmentID := range segmentIDs {
		segment, exists := s.segmentManager.GetSegment(segmentID)
		if !exists {
			continue
		}

		// Create segment log header
		s.segmentLogger.LogSegmentCreation(segmentID)

		// Read and log all entries from the segment
		pos := int64(0)
		segmentSize := segment.Size()

		for pos < segmentSize {
			entry, err := segment.Read(pos)
			if err != nil {
				s.logger.Error("Failed to read entry for visual logging",
					zap.Int("segmentID", segmentID),
					zap.Int64("position", pos),
					zap.Error(err))
				break
			}

			// Log the entry
			s.segmentLogger.LogEntry(segmentID, pos, entry)

			// Move to next entry
			pos += int64(entry.Size())
		}

		// If segment is inactive, mark it as closed in logs
		if !segment.IsActive() {
			s.segmentLogger.LogSegmentClosure(segmentID, segment.Size(), segment.EntryCount())
		}
	}

	// Generate overview
	s.segmentLogger.GenerateOverview(s.segmentManager.segments, s.hashTable)

	return nil
}

// Close closes the store and all its resources
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.segmentManager != nil {
		return s.segmentManager.Close()
	}

	return nil
}
