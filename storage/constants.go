package storage

import "time"

const (
	// ownRWOthR represents file permission 0644 (owner read/write, others read).
	ownRWOthR = 0o644

	// ownRWXOthRX represents directory permission 0755 (owner read/write/execute, others read/execute).
	ownRWXOthRX = 0o755

	// defaultLockTimeoutSeconds is the default timeout for lock acquisition.
	defaultLockTimeoutSeconds = 5

	// defaultChunkSizeBytes is the default chunk size for large I/O operations (1MB).
	defaultChunkSizeBytes = 1024 * 1024

	// defaultRetainedLogSize is the default minimum number of log entries to keep after truncation.
	defaultRetainedLogSize = 100

	// defaultIndexMapInitialCapacity is the default initial capacity for the index-to-offset map.
	defaultIndexMapInitialCapacity = 1024

	// MaxEntrySize is the maximum allowed size for a log entry (64MB).
	maxEntrySizeBytes = 64 * 1024 * 1024

	// lengthPrefixSize is the size of length prefixes in bytes.
	lengthPrefixSize = 4

	// walCRCFlag is set in bit 31 of the 4-byte WAL entry length prefix to indicate
	// a trailing 4-byte IEEE CRC32 checksum covering [lengthPrefix | payload].
	walCRCFlag = uint32(1 << 31)

	// walCRCSize is the size of the trailing IEEE CRC32 checksum in bytes.
	walCRCSize = 4

	// indexSize is the size of index field in binary format.
	indexSize = 8

	// termSize is the size of term field in binary format.
	termSize = 8

	// commandLengthSize is the size of command length field in binary format.
	commandLengthSize = 8

	// headerSize is the total size of binary entry header (index + term + data length).
	headerSize = indexSize + termSize + commandLengthSize

	// tmpSuffix is the suffix used for temporary files created during atomic write operations.
	tmpSuffix = ".tmp"

	// snapshotMetaFilename is the filename used to persist snapshot metadata (e.g., last included index and term).
	snapshotMetaFilename = "snapshot_meta.json"

	// snapshotDataFilename is the filename for the raw snapshot data representing a compacted state.
	snapshotDataFilename = "snapshot.dat"

	// snapshotMarkerFilename indicates an in-progress or recently committed snapshot operation.
	// Used for crash recovery to detect incomplete snapshots.
	snapshotMarkerFilename = "snapshot.marker"

	// recoveryMarkerFilename signals that the storage system is open or crashed uncleanly.
	// Created during initialization and removed only on clean Close().
	recoveryMarkerFilename = "recovery.marker"

	// metadataFilename stores log metadata such as the first and last persisted log index.
	metadataFilename = "metadata.json"

	// logFilename is the primary file for binary-encoded Raft log entries.
	logFilename = "log.dat"

	// stateFilename stores the persistent Raft state (current term and voted-for candidate).
	stateFilename = "state.json"

	// snapshotMarkerCommittedKey is a marker string written to the snapshot marker file
	// to indicate that the snapshot metadata has been successfully committed.
	snapshotMarkerCommittedKey = "meta_committed=true"

	// snapshotDataMagic identifies snapshot data files framed with an embedded
	// (LastIncludedIndex, LastIncludedTerm, CRC32) integrity header.
	snapshotDataMagic = "RSNP"

	// snapshotDataHeaderSize is 4B magic + 8B index + 8B term + 4B CRC32-IEEE.
	snapshotDataHeaderSize = 24

	// defaultSlowOpThreshold is the threshold duration to log warnings for slow operations (100ms).
	defaultSlowOpThreshold = 100 * time.Millisecond

	// latencySampleLimit defines the maximum number of recent latency samples to retain
	// per operation type (e.g., append, read, snapshot, etc.). These samples are used
	// to compute latency percentiles (P95, P99). When the buffer exceeds this limit,
	// the oldest samples are discarded in a FIFO manner.
	latencySampleLimit = 512
)
