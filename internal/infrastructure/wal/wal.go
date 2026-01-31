// Package wal implements a Write-Ahead Log for durable event persistence.
// It provides crash recovery, CRC checksums, and segment rotation.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/pkg/logging"
	"github.com/eventplatform/realtime-analytics/internal/pkg/metrics"
	"go.uber.org/zap"
)

// Record format:
// [4 bytes: length][4 bytes: CRC32][8 bytes: sequence][8 bytes: timestamp][N bytes: data]
const (
	headerSize    = 24               // length(4) + crc(4) + seq(8) + timestamp(8)
	maxRecordSize = 16 * 1024 * 1024 // 16MB max record
	segmentPrefix = "wal-"
	segmentSuffix = ".log"
)

var (
	ErrWALClosed       = errors.New("WAL is closed")
	ErrInvalidRecord   = errors.New("invalid record")
	ErrCorruptedRecord = errors.New("corrupted record (CRC mismatch)")
	ErrRecordTooLarge  = errors.New("record too large")
	ErrSegmentFull     = errors.New("segment full")
)

// WAL represents a Write-Ahead Log.
type WAL struct {
	mu sync.RWMutex

	dir            string
	maxSegmentSize int64
	syncMode       SyncMode

	currentFile    *os.File
	currentSegment uint64
	currentSize    int64
	sequence       uint64

	closed bool
	logger *logging.Logger
}

// SyncMode defines the durability level.
type SyncMode int

const (
	// SyncNone - no sync, fastest but may lose data on crash
	SyncNone SyncMode = iota
	// SyncBatch - sync periodically in background
	SyncBatch
	// SyncAlways - sync after every write, slowest but most durable
	SyncAlways
)

// Options configures the WAL.
type Options struct {
	Dir            string
	MaxSegmentSize int64    // Max size per segment file
	SyncMode       SyncMode // Sync behavior
}

// DefaultOptions returns default WAL options.
func DefaultOptions(dir string) Options {
	return Options{
		Dir:            dir,
		MaxSegmentSize: 128 * 1024 * 1024, // 128MB
		SyncMode:       SyncBatch,
	}
}

// New creates a new WAL instance.
func New(opts Options) (*WAL, error) {
	if err := os.MkdirAll(opts.Dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create WAL directory: %w", err)
	}

	w := &WAL{
		dir:            opts.Dir,
		maxSegmentSize: opts.MaxSegmentSize,
		syncMode:       opts.SyncMode,
		logger:         logging.Default().WithComponent("wal"),
	}

	// Find and open the latest segment
	segments, err := w.listSegments()
	if err != nil {
		return nil, err
	}

	if len(segments) == 0 {
		// Create first segment
		if err := w.createSegment(0); err != nil {
			return nil, err
		}
	} else {
		// Open the latest segment
		latestSegment := segments[len(segments)-1]
		if err := w.openSegment(latestSegment); err != nil {
			return nil, err
		}

		// Recover sequence number
		if err := w.recover(); err != nil {
			return nil, err
		}
	}

	// Start background sync if in batch mode
	if opts.SyncMode == SyncBatch {
		go w.backgroundSync()
	}

	w.logger.Info("WAL initialized",
		zap.String("dir", opts.Dir),
		zap.Int64("max_segment_size", opts.MaxSegmentSize),
		zap.Uint64("current_segment", w.currentSegment),
		zap.Uint64("sequence", w.sequence),
	)

	return w, nil
}

// Write appends a record to the WAL.
func (w *WAL) Write(data []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return 0, ErrWALClosed
	}

	if len(data) > maxRecordSize {
		return 0, ErrRecordTooLarge
	}

	startTime := time.Now()

	// Check if we need to rotate
	recordSize := int64(headerSize + len(data))
	if w.currentSize+recordSize > w.maxSegmentSize {
		if err := w.rotate(); err != nil {
			return 0, fmt.Errorf("failed to rotate segment: %w", err)
		}
	}

	// Prepare record
	w.sequence++
	seq := w.sequence
	timestamp := uint64(time.Now().UnixNano())

	record := make([]byte, headerSize+len(data))

	// Write length
	binary.BigEndian.PutUint32(record[0:4], uint32(len(data)))

	// Write sequence
	binary.BigEndian.PutUint64(record[8:16], seq)

	// Write timestamp
	binary.BigEndian.PutUint64(record[16:24], timestamp)

	// Write data
	copy(record[headerSize:], data)

	// Calculate and write CRC
	crc := crc32.ChecksumIEEE(record[8:])
	binary.BigEndian.PutUint32(record[4:8], crc)

	// Write to file
	n, err := w.currentFile.Write(record)
	if err != nil {
		w.sequence-- // Rollback sequence
		return 0, fmt.Errorf("failed to write record: %w", err)
	}

	w.currentSize += int64(n)
	metrics.WALWritesTotal.Inc()

	// Sync if needed
	if w.syncMode == SyncAlways {
		syncStart := time.Now()
		if err := w.currentFile.Sync(); err != nil {
			return 0, fmt.Errorf("failed to sync: %w", err)
		}
		metrics.WALSyncLatency.Observe(time.Since(syncStart).Seconds())
	}

	metrics.WALWriteLatency.Observe(time.Since(startTime).Seconds())

	return seq, nil
}

// Read reads a record at the given sequence number.
func (w *WAL) Read(sequence uint64) ([]byte, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if w.closed {
		return nil, ErrWALClosed
	}

	// Find the segment containing this sequence
	segments, err := w.listSegments()
	if err != nil {
		return nil, err
	}

	for _, seg := range segments {
		data, err := w.readFromSegment(seg, sequence)
		if err == nil {
			return data, nil
		}
		if err != ErrInvalidRecord {
			return nil, err
		}
	}

	return nil, ErrInvalidRecord
}

// Iterate reads all records from a starting sequence.
func (w *WAL) Iterate(fromSequence uint64, fn func(seq uint64, timestamp uint64, data []byte) error) error {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if w.closed {
		return ErrWALClosed
	}

	segments, err := w.listSegments()
	if err != nil {
		return err
	}

	for _, seg := range segments {
		if err := w.iterateSegment(seg, fromSequence, fn); err != nil {
			return err
		}
	}

	return nil
}

// Sync forces a sync of the current segment.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrWALClosed
	}

	return w.currentFile.Sync()
}

// Close closes the WAL.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}

	w.closed = true

	if w.currentFile != nil {
		if err := w.currentFile.Sync(); err != nil {
			return err
		}
		return w.currentFile.Close()
	}

	return nil
}

// Truncate removes segments older than the given sequence.
func (w *WAL) Truncate(beforeSequence uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	segments, err := w.listSegments()
	if err != nil {
		return err
	}

	for _, seg := range segments {
		if seg == w.currentSegment {
			continue // Never delete current segment
		}

		// Check if segment only contains sequences before the cutoff
		lastSeq, err := w.getLastSequence(seg)
		if err != nil {
			continue
		}

		if lastSeq < beforeSequence {
			path := w.segmentPath(seg)
			if err := os.Remove(path); err != nil {
				w.logger.Warn("failed to remove segment",
					zap.Uint64("segment", seg),
					zap.Error(err),
				)
			} else {
				w.logger.Info("removed segment",
					zap.Uint64("segment", seg),
					zap.Uint64("last_sequence", lastSeq),
				)
			}
		}
	}

	return nil
}

// Internal methods

func (w *WAL) segmentPath(segment uint64) string {
	return filepath.Join(w.dir, fmt.Sprintf("%s%08d%s", segmentPrefix, segment, segmentSuffix))
}

func (w *WAL) listSegments() ([]uint64, error) {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return nil, err
	}

	var segments []uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()
		if !strings.HasPrefix(name, segmentPrefix) || !strings.HasSuffix(name, segmentSuffix) {
			continue
		}

		numStr := strings.TrimPrefix(strings.TrimSuffix(name, segmentSuffix), segmentPrefix)
		num, err := strconv.ParseUint(numStr, 10, 64)
		if err != nil {
			continue
		}

		segments = append(segments, num)
	}

	sort.Slice(segments, func(i, j int) bool {
		return segments[i] < segments[j]
	})

	return segments, nil
}

func (w *WAL) createSegment(segment uint64) error {
	path := w.segmentPath(segment)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return err
	}

	w.currentFile = file
	w.currentSegment = segment
	w.currentSize = 0

	return nil
}

func (w *WAL) openSegment(segment uint64) error {
	path := w.segmentPath(segment)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return err
	}

	w.currentFile = file
	w.currentSegment = segment
	w.currentSize = info.Size()

	return nil
}

func (w *WAL) rotate() error {
	// Close current segment
	if w.currentFile != nil {
		if err := w.currentFile.Sync(); err != nil {
			return err
		}
		if err := w.currentFile.Close(); err != nil {
			return err
		}
	}

	// Create new segment
	newSegment := w.currentSegment + 1
	if err := w.createSegment(newSegment); err != nil {
		return err
	}

	w.logger.Info("rotated to new segment",
		zap.Uint64("segment", newSegment),
	)

	return nil
}

func (w *WAL) recover() error {
	// Read through the current segment to find the last sequence
	file, err := os.Open(w.segmentPath(w.currentSegment))
	if err != nil {
		return err
	}
	defer file.Close()

	header := make([]byte, headerSize)
	var lastSeq uint64

	for {
		_, err := io.ReadFull(file, header)
		if err == io.EOF {
			break
		}
		if err != nil {
			// Truncate corrupted tail
			w.logger.Warn("truncating corrupted tail during recovery")
			break
		}

		length := binary.BigEndian.Uint32(header[0:4])
		seq := binary.BigEndian.Uint64(header[8:16])

		// Skip data
		if _, err := file.Seek(int64(length), io.SeekCurrent); err != nil {
			break
		}

		lastSeq = seq
	}

	w.sequence = lastSeq
	return nil
}

func (w *WAL) readFromSegment(segment, targetSeq uint64) ([]byte, error) {
	file, err := os.Open(w.segmentPath(segment))
	if err != nil {
		return nil, err
	}
	defer file.Close()

	header := make([]byte, headerSize)

	for {
		_, err := io.ReadFull(file, header)
		if err == io.EOF {
			return nil, ErrInvalidRecord
		}
		if err != nil {
			return nil, err
		}

		length := binary.BigEndian.Uint32(header[0:4])
		storedCRC := binary.BigEndian.Uint32(header[4:8])
		seq := binary.BigEndian.Uint64(header[8:16])

		data := make([]byte, length)
		if _, err := io.ReadFull(file, data); err != nil {
			return nil, err
		}

		if seq == targetSeq {
			// Verify CRC
			record := make([]byte, 16+len(data))
			copy(record[0:8], header[8:16])
			copy(record[8:16], header[16:24])
			copy(record[16:], data)

			if crc32.ChecksumIEEE(record) != storedCRC {
				return nil, ErrCorruptedRecord
			}

			return data, nil
		}
	}
}

func (w *WAL) iterateSegment(segment, fromSeq uint64, fn func(seq uint64, timestamp uint64, data []byte) error) error {
	file, err := os.Open(w.segmentPath(segment))
	if err != nil {
		return err
	}
	defer file.Close()

	header := make([]byte, headerSize)

	for {
		_, err := io.ReadFull(file, header)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		length := binary.BigEndian.Uint32(header[0:4])
		storedCRC := binary.BigEndian.Uint32(header[4:8])
		seq := binary.BigEndian.Uint64(header[8:16])
		timestamp := binary.BigEndian.Uint64(header[16:24])

		data := make([]byte, length)
		if _, err := io.ReadFull(file, data); err != nil {
			return err
		}

		if seq < fromSeq {
			continue
		}

		// Verify CRC
		record := make([]byte, 16+len(data))
		copy(record[0:8], header[8:16])
		copy(record[8:16], header[16:24])
		copy(record[16:], data)

		if crc32.ChecksumIEEE(record) != storedCRC {
			w.logger.Warn("skipping corrupted record", zap.Uint64("sequence", seq))
			continue
		}

		if err := fn(seq, timestamp, data); err != nil {
			return err
		}
	}
}

func (w *WAL) getLastSequence(segment uint64) (uint64, error) {
	file, err := os.Open(w.segmentPath(segment))
	if err != nil {
		return 0, err
	}
	defer file.Close()

	header := make([]byte, headerSize)
	var lastSeq uint64

	for {
		_, err := io.ReadFull(file, header)
		if err == io.EOF {
			break
		}
		if err != nil {
			break
		}

		length := binary.BigEndian.Uint32(header[0:4])
		seq := binary.BigEndian.Uint64(header[8:16])

		if _, err := file.Seek(int64(length), io.SeekCurrent); err != nil {
			break
		}

		lastSeq = seq
	}

	return lastSeq, nil
}

func (w *WAL) backgroundSync() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return
		}
		if w.currentFile != nil {
			syncStart := time.Now()
			_ = w.currentFile.Sync()
			metrics.WALSyncLatency.Observe(time.Since(syncStart).Seconds())
		}
		w.mu.Unlock()
	}
}
