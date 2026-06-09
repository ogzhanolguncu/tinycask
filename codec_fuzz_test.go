package main

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func FuzzRoundTrip(f *testing.F) {
	// typical
	f.Add(int64(1717777777000), byte(PUT), []byte("Oz"), []byte("Testing_Ideas"))

	// boundaries per field
	f.Add(int64(0), byte(PUT), []byte("k"), []byte("v"))                                          // zero epoch
	f.Add(int64(math.MaxInt64), byte(PUT), []byte("k"), []byte("v"))                              // max epoch
	f.Add(int64(math.MinInt64), byte(PUT), []byte("k"), []byte("v"))                              // min epoch (round-trip bits)
	f.Add(int64(1), byte(DELETE), []byte("k"), []byte{})                                          // DELETE, empty value
	f.Add(int64(1), byte(PUT), []byte("k"), []byte{})                                             // PUT with empty value (legal? decide!)
	f.Add(int64(1), byte(PUT), []byte{0x00}, []byte{0x00})                                        // non-printable, zero bytes
	f.Add(int64(1), byte(PUT), []byte("ключ"), []byte("значение"))                                // multibyte UTF-8
	f.Add(int64(1), byte(PUT), bytes.Repeat([]byte("k"), 4096), bytes.Repeat([]byte("v"), 1<<16)) // large
	f.Add(int64(1), byte(0xFF), []byte("k"), []byte("v"))                                         // invalid type → exercises the Skip path

	f.Fuzz(func(t *testing.T, epoch int64, typ byte, key, val []byte) {
		if len(key) == 0 || !isValidOp(OpType(typ)) {
			t.Skip()
		}

		encoded := encode(epoch, OpType(typ), key, val)
		decoded, err := decode(encoded)
		require.NoError(t, err, "decode of freshly encoded data")

		require.Equal(t, epoch, decoded.Epoch, "epoch mismatch")
		require.Equal(t, OpType(typ), decoded.Type, "type mismatch")
		require.Equal(t, string(key), decoded.Key, "key mismatch")
		require.Equal(t, val, decoded.Value, "value mismatch")
	})
}

// Second property: decode must never panic on arbitrary bytes —
// it should return an error for anything malformed
func FuzzDecodeNeverPanics(f *testing.F) {
	f.Add([]byte{})             // empty
	f.Add([]byte{0, 1, 2})      // shorter than header
	f.Add(make([]byte, Header)) // exactly header, zero CRC
	valid := encode(123, PUT, []byte("k"), []byte("v"))
	f.Add(valid)                // fully valid
	f.Add(valid[:len(valid)-1]) // truncated tail → CRC fails
	corrupt := bytes.Clone(valid)
	corrupt[offType] ^= 0xFF
	f.Add(corrupt)                                                        // flipped type byte → CRC fails
	f.Add(encode(123, PUT, []byte("k"), bytes.Repeat([]byte("v"), 1000))) // bigger valid record

	f.Fuzz(func(t *testing.T, data []byte) {
		require.NotPanics(t, func() {
			_, _ = decode(data)
		})
	})
}
