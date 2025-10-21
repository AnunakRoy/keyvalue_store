package store

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// SegmentLogger creates human-readable log files for segments
type SegmentLogger struct {
	basePath string
	enabled  bool
}

// NewSegmentLogger creates a new segment logger
func NewSegmentLogger(basePath string, enabled bool) *SegmentLogger {
	if enabled {
		// Create logs directory
		logsPath := filepath.Join(basePath, "logs")
		os.MkdirAll(logsPath, 0755)
	}

	return &SegmentLogger{
		basePath: basePath,
		enabled:  enabled,
	}
}

// LogSegmentCreation logs when a new segment is created
func (sl *SegmentLogger) LogSegmentCreation(segmentID int) error {
	if !sl.enabled {
		return nil
	}

	logPath := sl.getLogPath(segmentID)
	file, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer file.Close()

	header := fmt.Sprintf(`╔══════════════════════════════════════════════════════════════════╗
║                    SEGMENT %d LOG FILE                          ║
╚══════════════════════════════════════════════════════════════════╝

Created: %s
Status: ACTIVE

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
                              ENTRIES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

`,
		segmentID,
		time.Now().Format("2006-01-02 15:04:05"))

	_, err = file.WriteString(header)
	return err
}

// LogEntry logs an entry being written to a segment
func (sl *SegmentLogger) LogEntry(segmentID int, offset int64, entry *Entry) error {
	if !sl.enabled {
		return nil
	}

	logPath := sl.getLogPath(segmentID)
	file, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	timestamp := time.Unix(int64(entry.Timestamp), 0).Format("2006-01-02 15:04:05")
	
	var entryType string
	var valueDisplay string
	
	if entry.IsTombstone() {
		entryType = "TOMBSTONE"
		valueDisplay = "[DELETED]"
	} else {
		entryType = "SET"
		if len(entry.Value) > 50 {
			valueDisplay = fmt.Sprintf("%s... (%d bytes)", string(entry.Value[:50]), entry.ValueSize)
		} else {
			valueDisplay = string(entry.Value)
		}
	}

	logEntry := fmt.Sprintf(`┌─────────────────────────────────────────────────────────────────┐
│ Offset: %-56d │
│ Type: %-58s │
│ Timestamp: %-52s │
├─────────────────────────────────────────────────────────────────┤
│ Key: %-59s │
│ Value: %-57s │
│ Key Size: %-18d Value Size: %-18d │
│ Total Entry Size: %-46d │
└─────────────────────────────────────────────────────────────────┘

`,
		offset,
		entryType,
		timestamp,
		string(entry.Key),
		valueDisplay,
		entry.KeySize,
		entry.ValueSize,
		entry.Size())

	_, err = file.WriteString(logEntry)
	return err
}

// LogSegmentClosure logs when a segment becomes inactive
func (sl *SegmentLogger) LogSegmentClosure(segmentID int, finalSize int64, entryCount int) error {
	if !sl.enabled {
		return nil
	}

	logPath := sl.getLogPath(segmentID)
	file, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	footer := fmt.Sprintf(`
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
                         SEGMENT CLOSED
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Closed: %s
Status: INACTIVE
Final Size: %d bytes
Total Entries: %d

This segment is now read-only and may be compacted.
`,
		time.Now().Format("2006-01-02 15:04:05"),
		finalSize,
		entryCount)

	_, err = file.WriteString(footer)
	return err
}

// LogSegmentDeletion logs when a segment is deleted during compaction
func (sl *SegmentLogger) LogSegmentDeletion(segmentID int) error {
	if !sl.enabled {
		return nil
	}

	logPath := sl.getLogPath(segmentID)
	file, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	deletionNote := fmt.Sprintf(`
╔══════════════════════════════════════════════════════════════════╗
║                     SEGMENT DELETED                              ║
╚══════════════════════════════════════════════════════════════════╝

Deleted: %s
Reason: Compaction - All live data has been migrated to newer segments

This segment file will be removed from disk.
`,
		time.Now().Format("2006-01-02 15:04:05"))

	_, err = file.WriteString(deletionNote)
	return err
}

// LogCompactionStart creates a compaction log file
func (sl *SegmentLogger) LogCompactionStart(segmentsToCompact []int) error {
	if !sl.enabled {
		return nil
	}

	logPath := filepath.Join(sl.basePath, "logs", fmt.Sprintf("compaction_%s.log",
		time.Now().Format("20060102_150405")))
	
	file, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer file.Close()

	header := fmt.Sprintf(`╔══════════════════════════════════════════════════════════════════╗
║                     COMPACTION LOG                               ║
╚══════════════════════════════════════════════════════════════════╝

Started: %s

Segments being compacted: %v

Process:
1. Scanning all entries in inactive segments
2. Identifying live entries (latest version of each key)
3. Writing live entries to new segments
4. Updating in-memory hash index
5. Deleting old segment files

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

`,
		time.Now().Format("2006-01-02 15:04:05"),
		segmentsToCompact)

	_, err = file.WriteString(header)
	return err
}

// LogCompactionResult logs the result of compaction
func (sl *SegmentLogger) LogCompactionResult(stats *CompactionStats) error {
	if !sl.enabled {
		return nil
	}

	logPath := filepath.Join(sl.basePath, "logs", fmt.Sprintf("compaction_%s.log",
		stats.CompactionStartTime.Format("20060102_150405")))
	
	file, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	result := fmt.Sprintf(`
COMPACTION RESULTS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

⏱️  Duration: %v

📊 Before:
   Segments: %d
   Total Entries Scanned: %d
   Total Bytes Scanned: %d bytes

🗑️  Removed:
   Stale Entries: %d
   Stale Bytes: %d bytes

✅ After:
   Segments: %d
   Live Entries Kept: %d
   Live Bytes Kept: %d bytes
   Segments Deleted: %d

💾 Savings:
   Bytes Saved: %d bytes
   Fragmentation Ratio: %.2f%%
   Space Saved: %.2f%%

Completed: %s

╔══════════════════════════════════════════════════════════════════╗
║                   COMPACTION SUCCESSFUL                          ║
╚══════════════════════════════════════════════════════════════════╝
`,
		stats.CompactionDuration,
		stats.SegmentsBeforeCompaction,
		stats.TotalEntriesScanned,
		stats.TotalBytesScanned,
		stats.StaleEntriesFound,
		stats.StaleBytesFound,
		stats.SegmentsAfterCompaction,
		stats.LiveEntriesKept,
		stats.LiveBytesKept,
		stats.SegmentsDeleted,
		stats.BytesSaved,
		stats.FragmentationRatio*100,
		stats.SpaceSavedPercent,
		time.Now().Format("2006-01-02 15:04:05"))

	_, err = file.WriteString(result)
	return err
}

// getLogPath returns the path for a segment's log file
func (sl *SegmentLogger) getLogPath(segmentID int) string {
	return filepath.Join(sl.basePath, "logs", fmt.Sprintf("segment_%d.log", segmentID))
}

// GenerateOverview creates an overview file of all segments
func (sl *SegmentLogger) GenerateOverview(segments map[int]*Segment, hashTable *HashTable) error {
	if !sl.enabled {
		return nil
	}

	logPath := filepath.Join(sl.basePath, "logs", "overview.log")
	file, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer file.Close()

	totalKeys, totalLiveSize := hashTable.Stats()
	totalDiskSize := int64(0)
	for _, segment := range segments {
		totalDiskSize += segment.Size()
	}

	fragmentationRatio := 0.0
	if totalDiskSize > 0 {
		fragmentationRatio = (1.0 - (float64(totalLiveSize) / float64(totalDiskSize))) * 100
	}

	overview := fmt.Sprintf(`╔══════════════════════════════════════════════════════════════════╗
║                  DATABASE OVERVIEW                               ║
╚══════════════════════════════════════════════════════════════════╝

Generated: %s

📊 STATISTICS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Total Keys: %d
Total Segments: %d
Total Disk Size: %d bytes
Live Data Size: %d bytes
Fragmentation: %.2f%%

📁 SEGMENT DETAILS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
`,
		time.Now().Format("2006-01-02 15:04:05"),
		totalKeys,
		len(segments),
		totalDiskSize,
		totalLiveSize,
		fragmentationRatio)

	file.WriteString(overview)

	// List each segment
	for id, segment := range segments {
		status := "INACTIVE"
		if segment.IsActive() {
			status = "ACTIVE"
		}

		segmentInfo := fmt.Sprintf(`
Segment %d: %s
  Size: %d bytes
  Entries: %d
  Path: %s
`,
			id,
			status,
			segment.Size(),
			segment.EntryCount(),
			segment.Path())

		file.WriteString(segmentInfo)
	}

	footer := `
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

For detailed segment logs, see individual segment_N.log files.
For compaction history, see compaction_*.log files.
`
	file.WriteString(footer)

	return nil
}
