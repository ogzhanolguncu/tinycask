package main

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"

	contract "github.com/ogzhanolguncu/tinycask/pkg"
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

type Block struct {
	Epoch     int64
	Type      OpType
	KeySize   uint32
	ValueSize uint32
	Key       string
	Value     []byte
}

func encode(epoch int64, typ OpType, key, val []byte) []byte {
	contract.Require(len(key) > 0, "key must not be empty")
	contract.Require(len(key) <= math.MaxUint32, "key too large: %d bytes (max %d)", len(key), math.MaxUint32)
	contract.Require(len(val) <= math.MaxUint32, "val too large: %d bytes (max %d)", len(val), math.MaxUint32)
	contract.Require(isValidOp(typ), "invalid op type 0x%02x (valid: PUT=0x00, DELETE=0x01)", typ)

	buf := make([]byte, Header+len(key)+len(val))
	binary.LittleEndian.PutUint64(buf[offEpoch:], uint64(epoch))
	buf[offType] = byte(typ)
	binary.LittleEndian.PutUint32(buf[offKeySize:], uint32(len(key)))
	binary.LittleEndian.PutUint32(buf[offValueSize:], uint32(len(val)))
	copy(buf[offKey:], key)
	copy(buf[offKey+len(key):], val)
	binary.LittleEndian.PutUint32(buf[offCRC:offCRC+crcSize], crc32.ChecksumIEEE(buf[offEpoch:]))

	return buf
}

func decodeValue(data []byte) ([]byte, error) {
	if len(data) < Header {
		return nil, fmt.Errorf("record too short: %d bytes, need at least %d", len(data), Header)
	}
	crc := binary.LittleEndian.Uint32(data[offCRC : offCRC+crcSize])
	if crc != crc32.ChecksumIEEE(data[offEpoch:]) {
		return nil, fmt.Errorf("crc mismatch")
	}
	keySize := binary.LittleEndian.Uint32(data[offKeySize:offValueSize])
	valSize := binary.LittleEndian.Uint32(data[offValueSize:offKey])
	if Header+int(keySize)+int(valSize) != len(data) {
		return nil, fmt.Errorf("sizes inconsistent with buffer")
	}
	return data[offKey+keySize:], nil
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
	block.Epoch = int64(binary.LittleEndian.Uint64(data[offEpoch:offType]))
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

const (
	offHintEpoch     = 0
	offHintKeySize   = offHintEpoch + 8
	offHintValueSize = offHintKeySize + 4
	offHintRecordOff = offHintValueSize + 4
	HintHeader       = offHintRecordOff + 4
)

func hintEncode(hint HintBlock, key []byte) []byte {
	buf := make([]byte, HintHeader+len(key))
	binary.LittleEndian.PutUint64(buf[offHintEpoch:], uint64(hint.Epoch))

	binary.LittleEndian.PutUint32(buf[offHintKeySize:], uint32(hint.KeySize))
	binary.LittleEndian.PutUint32(buf[offHintValueSize:], uint32(hint.ValueSize))
	binary.LittleEndian.PutUint32(buf[offHintRecordOff:], uint32(hint.RecordOff))
	copy(buf[HintHeader:], key)

	return buf
}

func hintDecode(data []byte) (HintBlock, error) {
	if len(data) < HintHeader {
		return HintBlock{}, fmt.Errorf("record too short: %d bytes, need at least %d", len(data), HintHeader)
	}

	block := HintBlock{}
	block.Epoch = int64(binary.LittleEndian.Uint64(data[offHintEpoch:offHintKeySize]))
	block.KeySize = binary.LittleEndian.Uint32(data[offHintKeySize:offHintValueSize])
	block.ValueSize = binary.LittleEndian.Uint32(data[offHintValueSize:offHintRecordOff])
	block.RecordOff = binary.LittleEndian.Uint32(data[offHintRecordOff : offHintRecordOff+4])

	if HintHeader+int(block.KeySize) != len(data) {
		return HintBlock{}, fmt.Errorf("sizes inconsistent with buffer: header=%d key=%d total=%d",
			HintHeader, block.KeySize, len(data))
	}

	block.Key = string(data[HintHeader : HintHeader+block.KeySize])

	return block, nil
}
