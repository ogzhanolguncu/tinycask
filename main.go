package main

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"iter"
	"log"
	"math"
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
	encoded := encode(uint64(time.Now().UnixMilli()), PUT, []byte("Oz"), []byte("Testing_Ideas"))
	log.Printf("Encoded:\n%s", hex.Dump(encoded))
	log.Printf("\n\n")
	decoded, err := decode(encoded)
	if err != nil {
		log.Fatalf("decode: %v", err)
	}
	log.Printf("Decoded:\n%+v", decoded)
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
	Value     string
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
	block.Value = string(data[offKey+block.KeySize:])

	return block, nil
}

var (
	ErrKeyNotFound    = errors.New("tinycask: key not found")
	ErrDatabaseClosed = errors.New("tinycask: database closed")
	ErrChecksumFailed = errors.New("tinycask: checksum failed")
	ErrKeyTooLarge    = errors.New("tinycask: key too large")
	ErrValueTooLarge  = errors.New("tinycask: value too large")
	ErrEmptyKey       = errors.New("tinycask: empty key")
)

type Tinycask interface {
	Get(key string) ([]byte, error)
	Put(key string, value []byte) error
	Delete(key string) error
	Keys() iter.Seq[string]
	Fold(fn func(key string, value []byte) bool) error
	Close() error
}

func Open(dir string) (Tinycask, error)
