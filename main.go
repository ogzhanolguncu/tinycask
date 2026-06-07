package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"iter"
	"log"
	"math"
	"os"
	"sync"
	"time"

	contract "github.com/ogzhanolguncu/bitcask/pkg"
)

const (
	offCRC       = 0
	crcSize      = 4
	offEpoch     = offCRC + crcSize
	offType      = offEpoch + 8
	offKeySize   = offType + 1
	offValueSize = offKeySize + 4
	offKey       = offValueSize + 4
	// Header order is:
	// CRC => 4 bytes
	// Epoch => 8 bytes
	// Type => 0x00 PUT, 0x01 DELETE => 1 byte
	// Key Size => 4 byte
	// Value size => 4 byte
	Header = offKey // header ends where the key begins
)

type OpType byte

const (
	PUT    OpType = 0x00
	DELETE OpType = 0x01
)

var validOps = map[OpType]bool{
	PUT:    true,
	DELETE: true,
}

func isValidOp(b OpType) bool {
	_, ok := validOps[b]
	return ok
}

func main() {
	tinycask, err := Open(fmt.Sprintf("data/%09d.data", 1))
	if err != nil {
		log.Fatalf("tinycask open: %v", err)
	}

	tinycask.Put("oz", []byte("testing-put"))
	if err != nil {
		log.Fatalf("tinycask put: %v", err)
	}

	data, err := tinycask.Get("oz")
	if err != nil {
		log.Fatalf("tinycask get: %v", err)
	}
	log.Printf("%q returned %s", "oz", string(data))

	tinycask.Put("testing-second-record", []byte("second-record"))
	if err != nil {
		log.Fatalf("tinycask put: %v", err)
	}
	data, err = tinycask.Get("testing-second-record")
	if err != nil {
		log.Fatalf("tinycask get: %v", err)
	}
	log.Printf("%q returned %s", "testing-second-record", string(data))
}

func encode(epoch uint64, typ OpType, key, val []byte) []byte {
	contract.Require(len(key) > 0, "key must not be empty")
	contract.Require(len(key) <= math.MaxUint32, "key too large: %d bytes (max %d)", len(key), math.MaxUint32)
	contract.Require(len(val) <= math.MaxUint32, "val too large: %d bytes (max %d)", len(val), math.MaxUint32)
	contract.Require(isValidOp(typ), "invalid op type 0x%02x (valid: PUT=0x00, DELETE=0x01)", typ)

	buf := make([]byte, Header+len(key)+len(val))
	binary.LittleEndian.PutUint64(buf[offEpoch:], epoch)
	buf[offType] = byte(typ)
	binary.LittleEndian.PutUint32(buf[offKeySize:], uint32(len(key)))
	binary.LittleEndian.PutUint32(buf[offValueSize:], uint32(len(val)))
	copy(buf[offKey:], key)
	copy(buf[offKey+len(key):], val)
	binary.LittleEndian.PutUint32(buf[offCRC:offCRC+crcSize], crc32.ChecksumIEEE(buf[offEpoch:]))

	return buf
}

type Block struct {
	Epoch     uint64
	Type      OpType
	KeySize   uint32
	ValueSize uint32
	Key       string
	Value     []byte
}

func decode(data []byte) (Block, error) {
	if len(data) < Header {
		return Block{}, fmt.Errorf("record too short: %d bytes, need at least %d", len(data), Header)
	}

	crc := binary.LittleEndian.Uint32(data[offCRC : offCRC+crcSize])
	bcrc := crc32.ChecksumIEEE(data[offEpoch:])
	if crc != bcrc {
		return Block{}, fmt.Errorf("crc mismatch: stored=0x%08x computed=0x%08x", crc, bcrc)
	}

	block := Block{}
	block.Epoch = binary.LittleEndian.Uint64(data[offEpoch:offType])
	block.Type = OpType(data[offType])
	if !isValidOp(block.Type) {
		return Block{}, fmt.Errorf("invalid op type 0x%02x (valid: PUT=0x00, DELETE=0x01)", block.Type)
	}
	block.KeySize = binary.LittleEndian.Uint32(data[offKeySize:offValueSize])
	block.ValueSize = binary.LittleEndian.Uint32(data[offValueSize:offKey])

	if Header+int(block.KeySize)+int(block.ValueSize) != len(data) {
		return Block{}, fmt.Errorf("sizes inconsistent with buffer: header=%d key=%d val=%d total=%d",
			Header, block.KeySize, block.ValueSize, len(data))
	}

	block.Key = string(data[offKey : offKey+block.KeySize])
	block.Value = data[offKey+block.KeySize:]

	return block, nil
}

var (
	ErrKeyNotFound    = errors.New("tinycask: key not found")
	ErrDatabaseClosed = errors.New("tinycask: database closed")
	ErrChecksumFailed = errors.New("tinycask: checksum failed")
	ErrKeyTooLarge    = errors.New("tinycask: key too large")
	ErrValueTooLarge  = errors.New("tinycask: value too large")
	ErrEmptyKey       = errors.New("tinycask: empty key")
	ErrCorrupted      = errors.New("tinycask: data corrupted")
)

type Tinycask interface {
	Get(key string) ([]byte, error)
	Put(key string, val []byte) error
	Delete(key string) error
	Keys() iter.Seq[string]
	Fold(fn func(key string, val []byte) bool) error
	Close() error
}

type Entry struct {
	FileID      string
	ValueSize   uint32
	ValueOffset int64
	Epoch       int64
}

type tinycask struct {
	f      *os.File
	keydir map[string]Entry
	mu     *sync.RWMutex
	offset int
	dir    string
	broken bool
}

func Open(dir string) (Tinycask, error) {
	f, err := os.OpenFile(dir, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("cannot open the file at %s: %w", dir, err)
	}
	return &tinycask{
		f:      f,
		keydir: make(map[string]Entry),
		offset: 0,
		dir:    dir,
		broken: false,
		mu:     &sync.RWMutex{},
	}, nil
}

func (t *tinycask) Put(key string, val []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.broken {
		return ErrCorrupted
	}

	if key == "" {
		return ErrEmptyKey
	}
	if len(key) > math.MaxUint32 {
		return fmt.Errorf("key length %d exceeds maximum: %w", len(key), ErrKeyTooLarge)
	}
	if len(val) > math.MaxUint32 {
		return fmt.Errorf("value length %d exceeds maximum: %w", len(val), ErrValueTooLarge)
	}

	now := time.Now().UnixMilli()

	enc := encode(uint64(now), PUT, []byte(key), val)
	n, err := t.f.Write(enc)
	if err != nil {
		// remove the partial record so file length == t.offset again
		if n > 0 {
			if terr := t.f.Truncate(int64(t.offset)); terr != nil {
				t.broken = true // can't recover; refuse further writes to this file
				return fmt.Errorf("truncate after partial write: %v: %w", terr, ErrCorrupted)
			}
		}
		return err
	}

	valSize := len(val)
	valOffset := t.offset + Header + len(key)
	t.offset = valOffset + len(val)

	t.keydir[key] = Entry{
		FileID:      t.dir,
		ValueSize:   uint32(valSize),
		ValueOffset: int64(valOffset),
		Epoch:       now,
	}

	return nil
}

func (t *tinycask) Get(key string) ([]byte, error) {
	if key == "" {
		return nil, ErrEmptyKey
	}

	t.mu.RLock()
	e, found := t.keydir[key]
	t.mu.RUnlock()
	if !found {
		return nil, ErrKeyNotFound
	}

	buf := make([]byte, e.ValueSize)
	if _, err := t.f.ReadAt(buf, e.ValueOffset); err != nil {
		return nil, err
	}

	return buf, nil
}

func (t *tinycask) Delete(key string) error                 { return nil }
func (t *tinycask) Keys() iter.Seq[string]                  { return nil }
func (t *tinycask) Fold(fn func(string, []byte) bool) error { return nil }
func (t *tinycask) Close() error                            { return t.f.Close() }
