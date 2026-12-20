package kvstore

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const walSegmentSize = 5

type CompactionState int

const (
	StateDefault CompactionState = iota
	StateCompacting
	StateCompacted
)

// Metadata for a [walSegment]
type walSegmentMetadata struct {
	// index for the first entry in the segment
	FirstEntryIndex uint64 `json:"firstEntryIndex"`

	// index for the last entry in the segment
	LastEntryIndex uint64 `json:"lastEntryIndex"`

	// Represents whether a segment is closed or still accepting entries
	Closed bool `json:"closed"`

	// The index of the segment within the segmented logs
	SegmentIndex uint64 `json:"segmentIndex"`

	// When the segment was created
	CreatedAt time.Time `json:"createdAt"`

	// Unique identifier for the segment
	Id string `json:"id"`

	// Represents of the segment is compacted, compacting or uncompacted
	CompactionState CompactionState `json:"compactionState"`
}

// a [walSegment] represents a single segment within a [wal]
type walSegment struct {
	// Metadata for a [walSegment]
	meta *walSegmentMetadata

	// File on disk this segment writes to
	file *os.File

	// The file writer for writing to [walSegment.file]
	fileWriter *bufio.Writer

	// Mutex control for write access to [walSegment.file]
	writeMutex sync.Mutex

	// offset index that represents read start posotion for each key in [walSegment.file]
	keyOffsetIndex map[string]int64
}

// Factory for creating a new [walSegment]
func newWalSegment(meta *walSegmentMetadata) *walSegment {
	if meta == nil {
		return nil
	}

	segment := walSegment{
		meta:           meta,
		keyOffsetIndex: make(map[string]int64),
	}
	segment.loadKeyOffsetIndex()

	return &segment
}

// Path pointing to the file in which the segment saves its entries
func (meta *walSegmentMetadata) segmentLogFilePath() string {
	return filepath.Join("dat", fmt.Sprintf("wal_segment_%d_%s.wal", meta.SegmentIndex, meta.Id))
}

// Deletes the disk file associated with the segment
func (meta *walSegmentMetadata) deleteSegmentLogFile() error {
	return os.Remove(meta.segmentLogFilePath())
}

// True if the segment can no longer accept new entries
func (meta *walSegmentMetadata) isAtCapacity() bool {
	if meta.LastEntryIndex < meta.FirstEntryIndex {
		return false
	}
	return (meta.LastEntryIndex - meta.FirstEntryIndex) >= walSegmentSize
}

// Reads the entry from disk at given byte offset
func (walSegment *walSegment) ReadEntryAtOffset(offset int64) *walEntry {
	file, err := os.Open(walSegment.meta.segmentLogFilePath())
	if err != nil {
		return nil
	}

	file.Seek(offset, io.SeekStart)
	reader := bufio.NewReader(file)
	bytes, err := reader.ReadBytes('\n')
	if err != nil {
		return nil
	}

	var entry *walEntry = &walEntry{}
	err = json.Unmarshal(bytes, entry)
	if err != nil {
		panic(err)
	}

	return entry
}

// Appends a new entry at the end of the segments file on disk
func (walSegment *walSegment) writeEntry(entry *walEntry, index *uint64) error {
	if walSegment.meta.Closed {
		panic("cannot write to a closed segment")
	}

	if walSegment.meta.segmentLogFilePath() == "" {
		panic("invalid walSegment filename")
	}

	if walSegment.meta.isAtCapacity() {
		panic("current wal segment at capacity")
	}

	walSegment.writeMutex.Lock()
	defer walSegment.writeMutex.Unlock()

	if walSegment.file == nil || walSegment.fileWriter == nil {
		file, err := os.OpenFile(walSegment.meta.segmentLogFilePath(), os.O_CREATE|os.O_APPEND|os.O_RDWR, 0644)
		if err != nil {
			panic(err)
		}
		dbWriter := bufio.NewWriter(file)

		walSegment.file = file
		walSegment.fileWriter = dbWriter
	}

	if index != nil {
		entry.Index = *index
	} else {
		entry.Index = walSegment.meta.LastEntryIndex
	}

	//get the offset the new entry is to be written to
	offset, err := walSegment.file.Seek(0, io.SeekEnd)
	if err != nil {
		panic(err)
	}

	//write the entry to file
	bytes, _ := json.Marshal(entry)
	_, err = walSegment.fileWriter.Write(append(bytes, '\n'))
	walSegment.fileWriter.Flush()

	if err == nil {
		if index == nil {
			walSegment.meta.LastEntryIndex++
		}
	}

	//update the hash index with the offset of the new entry
	k, _ := entry.keyValue()
	walSegment.keyOffsetIndex[*k] = offset

	return err
}

// Build the offset-key mapping for the latest values of each key on the segment's [walSegment.file]
func (walSegment *walSegment) loadKeyOffsetIndex() error {
	if walSegment.meta.CompactionState == StateCompacting {
		return nil
	}

	os.Mkdir("dat", 0755)
	file, err := os.Open(walSegment.meta.segmentLogFilePath())

	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}

		return err
	}

	reader := bufio.NewReader(file)
	diskOffeset := int64(0)

	for {
		bytes, err := reader.ReadBytes('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				panic(err)
			}
			break
		}

		var entry walEntry
		json.Unmarshal(bytes, &entry)

		key, _ := entry.keyValue()

		walSegment.keyOffsetIndex[*key] = diskOffeset
		diskOffeset += int64(len(bytes))
	}

	return nil
}

type EntryOperation func(entry walEntry)

// Iterator againts each entry of a segment
func (walSegment *walSegment) processEntries(operation EntryOperation) {
	os.Mkdir("dat", 0755)
	file, err := os.Open(walSegment.meta.segmentLogFilePath())

	if err != nil {
		return
	}

	reader := bufio.NewReader(file)

	for {
		bytes, err := reader.ReadBytes('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				panic(err)
			}
			break
		}

		var entry walEntry
		json.Unmarshal(bytes, &entry)
		operation(entry)
	}
}

// Close a segment. i.e for whem it is at capacity and should not accept any new entries.
func (walSegment *walSegment) close() {
	if walSegment.fileWriter != nil {
		walSegment.fileWriter.Flush()
		walSegment.file.Close()
	}
	walSegment.meta.Closed = true
}
