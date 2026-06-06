package main

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"log"
	"time"
)

// Header order is:
// CRC => 4 bytes
// Epoch => 8 bytes
// Type => 0x00 PUT, 0x01 DELETE => 1 byte
// Key Size => 4 byte
// Value size => 4 byte
const Header = 4 + 8 + 1 + 4 + 4

func main() {
	encoded := encode(uint64(time.Now().UnixMilli()), 0x00, []byte("Oz"), []byte("Testing_Ideas"))
	log.Printf("Encoded:\n%s", hex.Dump(encoded))
	log.Printf("\n\n")
	decoded, _ := decode(encoded)
	log.Printf("Decoded:\n%+v", decoded)
}

func encode(epoch uint64, typ byte, key, val []byte) []byte {
	buf := make([]byte, Header+len(key)+len(val))
	binary.LittleEndian.PutUint64(buf[4:], epoch)
	buf[12] = typ
	binary.LittleEndian.PutUint32(buf[13:], uint32(len(key)))
	binary.LittleEndian.PutUint32(buf[17:], uint32(len(val)))
	copy(buf[21:], key)
	copy(buf[21+len(key):], val)
	binary.LittleEndian.PutUint32(buf[0:], crc32.ChecksumIEEE(buf[4:]))
	return buf
}

type Block struct {
	Epoch     uint64
	Type      byte
	KeySize   uint32
	ValueSize uint32
	Key       string
	Value     string
}

func decode(data []byte) (Block, error) {
	crc := binary.LittleEndian.Uint32(data[:4])
	bcrc := crc32.ChecksumIEEE(data[4:])
	if crc != bcrc {
		return Block{}, fmt.Errorf("crc does not match")
	}

	block := Block{}
	block.Epoch = binary.LittleEndian.Uint64(data[4:12])
	block.Type = data[12]
	block.KeySize = binary.LittleEndian.Uint32(data[13:17])
	block.ValueSize = binary.LittleEndian.Uint32(data[17:21])
	block.Key = string(data[21 : 21+block.KeySize])
	block.Value = string(data[21+block.KeySize:])
	return block, nil
}
