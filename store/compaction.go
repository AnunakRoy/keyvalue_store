package store

import (
	"fmt"
	"time"

	"go.uber.org/zap"
)

// CompactionConfig defines configuration for compaction behavior
type CompactionConfig struct {
	// MinSegmentsToCompact is the minimum number of inactive segments required to trigger compaction
	MinSegmentsToCompact int

	// FragmentationThreshold is the ratio of stale data to total data that triggers compaction
	// Example: 0.5 means compact when 50% of data is stale
	FragmentationThreshold float64

	// MaxSegmentsBeforeCompaction triggers compaction when segment count exceeds this
	MaxSegmentsBeforeCompaction int
}

// DefaultCompactionConfig returns sensible defaults
func DefaultCompactionConfig() CompactionConfig {
	return CompactionConfig{
		MinSegmentsToCompact:        2,
		FragmentationThreshold:      0.5, // Compact when 50% fragmentation
		MaxSegmentsBeforeCompaction: 5,
	}
}

// CompactionStats holds statistics about the compaction process
type CompactionStats struct {
	// Before compaction
	SegmentsBeforeCompaction int
	TotalEntriesScanned      int
	TotalBytesScanned        int64
	StaleEntriesFound        int
	StaleBytesFound          int64

	// After compaction
	SegmentsAfterCompaction int
	LiveEntriesKept         int
	LiveBytesKept           int64
	SegmentsDeleted         int

	// Performance
	CompactionStartTime time.Time
	CompactionEndTime   time.Time
	CompactionDuration  time.Duration

	// Savings
	BytesSaved         int64
	FragmentationRatio float64
	SpaceSavedPercent  float64
}

// Compact performs compaction on inactive segments, removing stale data and tombstones.
// The process: 1) Scan inactive segments to identify live entries using HashTable as source of truth,
// 2) Rewrite live entries to new segments, 3) Delete old segments, 4) Update statistics.
// This operation acquires a write lock and blocks all other operations during compaction.
func (s *Store) Compact() (*CompactionStats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	stats := &CompactionStats{
		CompactionStartTime: time.Now(),
	}

	s.logger.Info("Starting compaction process")

	if s.segmentManager == nil {
		return nil, fmt.Errorf("segment manager not initialized")
	}

	// Step 1: Get inactive segments (all except the active one)
	// Active segment continues to receive writes and is never compacted
	inactiveSegments := s.segmentManager.GetInactiveSegments()
	if len(inactiveSegments) == 0 {
		s.logger.Info("No inactive segments to compact")
		return nil, fmt.Errorf("no inactive segments to compact")
	}

	stats.SegmentsBeforeCompaction = len(inactiveSegments) + 1 // +1 for active segment
	s.logger.Info("Found inactive segments to compact",
		zap.Int("count", len(inactiveSegments)))

	// Log compaction start
	segmentIDs := make([]int, len(inactiveSegments))
	for i, seg := range inactiveSegments {
		segmentIDs[i] = seg.ID()
	}
	s.segmentLogger.LogCompactionStart(segmentIDs)

	// Step 2: Collect all live entries from inactive segments
	liveEntries := make([]*Entry, 0)
	segmentIDsToDelete := make([]int, 0)

	for _, segment := range inactiveSegments {
		s.logger.Info("Scanning segment for live entries",
			zap.Int("segmentID", segment.ID()),
			zap.Int64("size", segment.Size()))

		entries, staleCount, staleBytes, err := s.scanSegmentForCompaction(segment)
		if err != nil {
			s.logger.Error("Failed to scan segment",
				zap.Int("segmentID", segment.ID()),
				zap.Error(err))
			return nil, fmt.Errorf("failed to scan segment %d: %w", segment.ID(), err)
		}

		liveEntries = append(liveEntries, entries...)
		segmentIDsToDelete = append(segmentIDsToDelete, segment.ID())

		stats.TotalBytesScanned += segment.Size()
		stats.StaleEntriesFound += staleCount
		stats.StaleBytesFound += staleBytes
	}

	stats.LiveEntriesKept = len(liveEntries)
	s.logger.Info("Collected live entries",
		zap.Int("liveEntries", len(liveEntries)),
		zap.Int("staleEntries", stats.StaleEntriesFound))

	// Step 3: Write live entries to new compaction segments
	if len(liveEntries) > 0 {
		err := s.writeCompactedData(liveEntries, stats)
		if err != nil {
			s.logger.Error("Failed to write compacted data", zap.Error(err))
			return nil, fmt.Errorf("failed to write compacted data: %w", err)
		}
	}

	// Step 4: Delete old segment files
	for _, segmentID := range segmentIDsToDelete {
		// Log segment deletion before actually deleting
		s.segmentLogger.LogSegmentDeletion(segmentID)
		
		err := s.segmentManager.DeleteSegment(segmentID)
		if err != nil {
			s.logger.Error("Failed to delete segment",
				zap.Int("segmentID", segmentID),
				zap.Error(err))
			// Continue with other deletions even if one fails
		} else {
			stats.SegmentsDeleted++
		}
	}

	// Step 5: Calculate final statistics
	stats.SegmentsAfterCompaction = len(s.segmentManager.GetSegmentIDs())
	stats.CompactionEndTime = time.Now()
	stats.CompactionDuration = stats.CompactionEndTime.Sub(stats.CompactionStartTime)
	stats.BytesSaved = stats.StaleBytesFound
	if stats.TotalBytesScanned > 0 {
		stats.FragmentationRatio = float64(stats.StaleBytesFound) / float64(stats.TotalBytesScanned)
		stats.SpaceSavedPercent = (float64(stats.BytesSaved) / float64(stats.TotalBytesScanned)) * 100
	}

	s.logger.Info("Compaction completed successfully",
		zap.Duration("duration", stats.CompactionDuration),
		zap.Int("segmentsDeleted", stats.SegmentsDeleted),
		zap.Int64("bytesSaved", stats.BytesSaved),
		zap.Float64("spaceSavedPercent", stats.SpaceSavedPercent))

	// Log compaction result
	s.segmentLogger.LogCompactionResult(stats)

	// Generate updated overview
	s.segmentLogger.GenerateOverview(s.segmentManager.segments, s.hashTable)

	return stats, nil
}

// scanSegmentForCompaction scans a segment and identifies live entries by comparing
// each entry's location against the HashTable (source of truth for current values).
// Stale entries (overwritten values and tombstones) are counted but not kept.
// Returns: liveEntries, staleCount, staleBytes, error
func (s *Store) scanSegmentForCompaction(segment *Segment) ([]*Entry, int, int64, error) {
	liveEntries := make([]*Entry, 0)
	staleCount := 0
	staleBytes := int64(0)

	pos := int64(0)
	segmentSize := segment.Size()

	// Walk through entire segment sequentially
	for pos < segmentSize {
		entry, err := segment.Read(pos)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("failed to read entry at position %d: %w", pos, err)
		}

		key := string(entry.Key)

		// Compare this entry's location with what HashTable says is current
		// Only keep entries that match the HashTable's recorded location
		if s.isLiveEntry(segment.ID(), pos, key) {
			liveEntries = append(liveEntries, entry)
		} else {
			// This is stale data or tombstone - count for statistics
			staleCount++
			staleBytes += int64(entry.Size())
		}

		pos += int64(entry.Size())
	}

	return liveEntries, staleCount, staleBytes, nil
}

// isLiveEntry determines if an entry at a specific location is the current version of that key.
// The HashTable is the source of truth - it always points to the latest value for each key.
// If an entry's location (segmentID + offset) doesn't match the HashTable, it means the key
// was either updated (newer value exists) or deleted (tombstone applied).
func (s *Store) isLiveEntry(segmentID int, offset int64, key string) bool {
	hashEntry, exists := s.hashTable.Get(key)
	if !exists {
		// Key doesn't exist in hash table (deleted or never existed)
		return false
	}

	// Check if this entry's location matches what HashTable says is current
	return hashEntry.FileID == segmentID && hashEntry.ValuePos == offset
}

// writeCompactedData writes live entries to the active segment, updating the HashTable
// with their new locations. This effectively "relocates" all live data to contiguous space.
func (s *Store) writeCompactedData(entries []*Entry, stats *CompactionStats) error {
	for _, entry := range entries {
		key := string(entry.Key)

		// Write entry to active segment (creates new segments automatically if needed)
		segmentID, offset, err := s.segmentManager.Append(entry)
		if err != nil {
			return fmt.Errorf("failed to append entry during compaction: %w", err)
		}

		// Update HashTable to point to the new location
		s.hashTable.Put(key, segmentID, offset, entry.ValueSize, entry.Timestamp)

		stats.LiveBytesKept += int64(entry.Size())
	}

	return nil
}

// ShouldCompact determines if compaction should be triggered based on config
func (s *Store) ShouldCompact(config CompactionConfig) (bool, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.segmentManager == nil {
		return false, "segment manager not initialized"
	}

	inactiveSegments := s.segmentManager.GetInactiveSegments()
	totalSegments := len(s.segmentManager.GetSegmentIDs())

	// Check minimum segments threshold
	if len(inactiveSegments) < config.MinSegmentsToCompact {
		return false, fmt.Sprintf("insufficient inactive segments: %d < %d",
			len(inactiveSegments), config.MinSegmentsToCompact)
	}

	// Check total segments threshold
	if totalSegments >= config.MaxSegmentsBeforeCompaction {
		return true, fmt.Sprintf("total segments exceeded: %d >= %d",
			totalSegments, config.MaxSegmentsBeforeCompaction)
	}

	// Estimate fragmentation
	totalSize := int64(0)
	liveSize := int64(0)

	_, hashTableSize := s.hashTable.Stats()
	liveSize = hashTableSize

	for _, segment := range s.segmentManager.segments {
		totalSize += segment.Size()
	}

	if totalSize > 0 {
		fragmentationRatio := 1.0 - (float64(liveSize) / float64(totalSize))
		if fragmentationRatio >= config.FragmentationThreshold {
			return true, fmt.Sprintf("fragmentation exceeded: %.2f >= %.2f",
				fragmentationRatio, config.FragmentationThreshold)
		}
	}

	return false, "no compaction needed"
}

// GetCompactionStats returns current statistics useful for compaction decisions
func (s *Store) GetCompactionStats() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.segmentManager == nil {
		return map[string]interface{}{"error": "segment manager not initialized"}
	}

	totalSegments := len(s.segmentManager.GetSegmentIDs())
	inactiveSegments := len(s.segmentManager.GetInactiveSegments())
	totalKeys, liveDataSize := s.hashTable.Stats()

	totalDiskSize := int64(0)
	for _, segment := range s.segmentManager.segments {
		totalDiskSize += segment.Size()
	}

	fragmentationRatio := 0.0
	if totalDiskSize > 0 {
		fragmentationRatio = 1.0 - (float64(liveDataSize) / float64(totalDiskSize))
	}

	return map[string]interface{}{
		"totalSegments":        totalSegments,
		"inactiveSegments":     inactiveSegments,
		"activeSegments":       1,
		"totalKeys":            totalKeys,
		"liveDataSize":         liveDataSize,
		"totalDiskSize":        totalDiskSize,
		"fragmentationRatio":   fragmentationRatio,
		"fragmentationPercent": fragmentationRatio * 100,
	}
}
