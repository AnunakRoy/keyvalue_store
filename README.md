# LogKV: Bitcask-Inspired Key-Value Store

[![Go Version](https://img.shields.io/badge/Go-1.24%2B-blue)](https://golang.org/)

A lightweight, high-performance key-value store inspired by [Bitcask](https://riak.com/assets/bitcask-intro.pdf), featuring append-only logs, in-memory hash indexing, automatic compaction, and human-readable visual logging for observability.

Built for simplicity, speed, and durability—perfect for learning distributed systems, experimenting with storage engines, or using as a fast embedded KV store in your projects.

## Features

- **Append-Only Log Storage**: Sequential writes for maximum throughput
- **O(1) Reads**: In-memory HashTable index for instant lookups
- **Automatic Compaction**: Reclaim disk space by removing stale data
- **Visual Logging**: Human-readable logs showing all operations and data
- **HTTP API**: RESTful interface for remote access
- **CLI Tool**: Command-line interface for local operations
- **Crash Recovery**: Rebuild index from segment files on startup
- **Tombstone Deletion**: Space-efficient soft deletes
- **Segment Management**: Automatic rotation when segments reach size limits

## Architecture

### Core Components

- **HashTable**: In-memory index mapping keys to segment locations (FileID + Offset)
- **SegmentManager**: Manages multiple append-only log files with automatic rotation
- **Compaction Engine**: Scans inactive segments, rewrites live entries, reclaims space
- **Visual Logger**: Creates human-readable logs in `data/logs/` directory
- **HTTP Server**: REST API with fx dependency injection
- **CLI**: Cobra-based command-line interface

### How It Works

1. **Write**: Key-value pairs are appended to the active segment file
2. **Index**: HashTable is updated with the new entry's location
3. **Read**: HashTable lookup returns location, value is read from segment
4. **Delete**: Tombstone entry is appended, key is removed from HashTable
5. **Compact**: Inactive segments are scanned, live entries rewritten, old segments deleted
6. **Recovery**: On startup, all segments are scanned to rebuild the HashTable

## Quick Start

### Prerequisites

- Go 1.24 or higher
- Git
- Operating System: macOS, Linux, or Windows

### Installation

```bash
cd logkv-store

# Build binaries
go build -o bin/logkvd.exe ./cmd/logkvd
go build -o bin/logkv.exe ./cmd/logkv-cli
```

### Running the Server

```bash
# Start the server (default port :8080)
./bin/logkvd.exe

# Or customize the address
export LOGKV_ADDR=":9000"
./bin/logkvd.exe
```

The server will:
- Create `data/` directory for segment files
- Create `data/logs/` directory for human-readable visual logs
- Listen on the configured address (default `:8080`)
- Rebuild the HashTable index from existing segments on startup

### Using the CLI

```bash
# Set a key-value pair
./bin/logkv set mykey "hello world"

# Get a value
./bin/logkv get mykey

# Delete a key
./bin/logkv delete mykey

# List all keys
./bin/logkv list

# View statistics
./bin/logkv stats

# Trigger compaction
./bin/logkv compact

# Regenerate visual logs
./bin/logkv logs regenerate

# View server information
./bin/logkv server info

# Check version
./bin/logkv version
```

### HTTP API

All endpoints return JSON responses.

#### Basic Operations

```bash
# Set a key
curl -X POST http://localhost:8080/v1/set \
  -H "Content-Type: application/json" \
  -d '{"key": "mykey", "value": "hello world"}'

# Get a key
curl http://localhost:8080/v1/get/mykey

# Delete a key
curl -X DELETE http://localhost:8080/v1/delete/mykey

# List all keys
curl http://localhost:8080/v1/list

# Get statistics
curl http://localhost:8080/v1/stats
```

#### Compaction & Maintenance

```bash
# Trigger compaction
curl -X POST http://localhost:8080/v1/compact

# Regenerate visual logs
curl -X POST http://localhost:8080/v1/logs/regenerate
```

### Visual Logs

LogKV automatically generates human-readable logs in the `data/logs/` directory:

- `segment_N.log`: Detailed entries for each segment
- `overview.log`: Database overview with statistics
- `compaction_TIMESTAMP.log`: Compaction history and results

Example `segment_1.log`:
```
================================================================================
  SEGMENT #1
  Created: 2024-01-15 10:30:45
  Status: Active
================================================================================

[Entry #1] @ offset 0
  Key:       user:1001
  Value:     {"name":"Alice","role":"admin"}
  Timestamp: 2024-01-15 10:31:02
  Size:      45 bytes

[Entry #2] @ offset 45
  Key:       user:1002
  Value:     {"name":"Bob","role":"user"}
  Timestamp: 2024-01-15 10:31:15
  Size:      42 bytes
```

## Compaction

Compaction reclaims disk space by removing stale data and tombstones. The process:

1. Scans all inactive segments (active segment is never compacted)
2. Identifies live entries by comparing locations with the HashTable
3. Rewrites live entries to new segments
4. Deletes old segment files
5. Updates HashTable with new locations

### When to Compact

- Manually via CLI: `./bin/logkv compact`
- Manually via HTTP: `POST /v1/compact`
- Programmatically using `ShouldCompact()` with configurable thresholds:
  - Minimum number of inactive segments
  - Fragmentation ratio (% of stale data)
  - Maximum total segments

### Compaction Results

```bash
$ ./bin/logkv compact

Compaction completed successfully
--------------------------------------------------

Before Compaction:
  Segments: 5
  Total Size: 1024000 bytes

Stale Data Removed:
  Entries: 1250
  Size: 819200 bytes

After Compaction:
  Segments: 2
  Total Size: 204800 bytes

Space Savings:
  Reclaimed: 819200 bytes
  Saved: 80.00%
```

## Configuration

Configure via environment variables:

```bash
# Server bind address (default: ":8080")
export LOGKV_ADDR=":9000"

# Data directory (default: "data/")
export LOGKV_DATA_DIR="/var/lib/logkv"
```

Default settings are defined in `pkg/config/config.go`.

## Project Structure

```
logkv-store/
├── bin/                    # Compiled binaries
├── cli/                    # CLI commands and output formatting
│   ├── commands/          # Individual command implementations
│   └── output/            # Output formatting utilities
├── cmd/                   # Main entry points
│   ├── logkv-cli/         # CLI tool main
│   └── logkvd/            # Server daemon main
├── data/                  # Runtime data (gitignored)
│   ├── segment_*.log      # Binary segment files
│   └── logs/              # Human-readable visual logs
├── docs/                  # Documentation
├── engine/                # Database engine wrapper
├── examples/              # Test scripts and examples
├── pkg/                   # Shared packages
│   ├── config/           # Configuration management
│   └── logger/           # Logging utilities
├── server/               # HTTP server
├── store/                # Core storage engine
│   ├── compaction.go     # Compaction logic
│   ├── entry.go          # Entry encoding/decoding
│   ├── hash_table.go     # In-memory index
│   ├── segment.go        # Single segment file
│   ├── segment_manager.go # Multiple segments
│   ├── segment_logger.go  # Visual logging
│   └── store.go          # Main storage interface
└── types/                # Shared type definitions
```

## Current Limitations

- **Single Process**: No multi-process write coordination
- **Memory Constraint**: Entire HashTable must fit in memory
- **No Checksums**: No CRC verification on disk reads
- **Manual Compaction**: Background compaction not implemented
- **Basic Validation**: Minimal input validation on HTTP endpoints

## Performance Characteristics

- **Writes**: O(1) - append-only, no seeks
- **Reads**: O(1) - HashTable lookup + single disk read
- **Deletes**: O(1) - append tombstone, update HashTable
- **Compaction**: O(n) where n = total entries in inactive segments
- **Recovery**: O(n) where n = total entries across all segments

## Future Enhancements

Potential improvements for production use:

- **Checksums**: CRC32/XXH3 verification for data integrity
- **Bloom Filters**: Per-segment filters to reduce unnecessary disk reads
- **Background Compaction**: Automatic compaction based on thresholds
- **Compression**: Per-record or per-segment compression
- **TTL Support**: Automatic expiry with lazy cleanup
- **Batch Operations**: Multi-set/multi-get with pipelining
- **Metrics**: Prometheus/OpenTelemetry integration
- **Authentication**: API key or token-based auth layer
- **Snapshot/Restore**: Backup and restore utilities
- **Configurable Fsync**: Tunable durability vs performance tradeoffs

