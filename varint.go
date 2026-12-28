package avro

import (
	"fmt"
)

func appendUint32(dst []byte, u uint32) []byte {
	return append(dst, byte(u), byte(u>>8), byte(u>>16), byte(u>>24))
}

func appendUint64(dst []byte, u uint64) []byte {
	return append(dst, byte(u), byte(u>>8), byte(u>>16), byte(u>>24),
		byte(u>>32), byte(u>>40), byte(u>>48), byte(u>>56))
}

func appendVarint(dst []byte, i int32) []byte { return appendVarlong(dst, int64(i)) }

// appendVarlong appends i as a zigzag varint of 1 to 10 bytes. The switch is
// 30-50% faster than a loop at every length.
func appendVarlong(dst []byte, i int64) []byte {
	u := uint64(i)<<1 ^ uint64(i>>63)
	switch {
	case u < 1<<7:
		return append(dst, byte(u))
	case u < 1<<14:
		return append(dst, byte(u)|0x80, byte(u>>7))
	case u < 1<<21:
		return append(dst, byte(u)|0x80, byte(u>>7)|0x80, byte(u>>14))
	case u < 1<<28:
		return append(dst, byte(u)|0x80, byte(u>>7)|0x80, byte(u>>14)|0x80, byte(u>>21))
	case u < 1<<35:
		return append(dst, byte(u)|0x80, byte(u>>7)|0x80, byte(u>>14)|0x80, byte(u>>21)|0x80, byte(u>>28))
	case u < 1<<42:
		return append(dst, byte(u)|0x80, byte(u>>7)|0x80, byte(u>>14)|0x80, byte(u>>21)|0x80, byte(u>>28)|0x80, byte(u>>35))
	case u < 1<<49:
		return append(dst, byte(u)|0x80, byte(u>>7)|0x80, byte(u>>14)|0x80, byte(u>>21)|0x80, byte(u>>28)|0x80, byte(u>>35)|0x80, byte(u>>42))
	case u < 1<<56:
		return append(dst, byte(u)|0x80, byte(u>>7)|0x80, byte(u>>14)|0x80, byte(u>>21)|0x80, byte(u>>28)|0x80, byte(u>>35)|0x80, byte(u>>42)|0x80, byte(u>>49))
	case u < 1<<63:
		return append(dst, byte(u)|0x80, byte(u>>7)|0x80, byte(u>>14)|0x80, byte(u>>21)|0x80, byte(u>>28)|0x80, byte(u>>35)|0x80, byte(u>>42)|0x80, byte(u>>49)|0x80, byte(u>>56))
	default:
		return append(dst, byte(u)|0x80, byte(u>>7)|0x80, byte(u>>14)|0x80, byte(u>>21)|0x80, byte(u>>28)|0x80, byte(u>>35)|0x80, byte(u>>42)|0x80, byte(u>>49)|0x80, byte(u>>56)|0x80, byte(u>>63))
	}
}

// readInt reads a zigzag varint of 32 or 64 bits: at most 5 or 10 bytes.
func readInt(src []byte, bits int) (int64, []byte, error) {
	if len(src) > 0 && src[0] < 0x80 {
		u := int64(src[0])
		return u>>1 ^ -(u & 1), src[1:], nil
	}
	last, name := 9, "uvarlong" // last is the byte that must end the varint
	if bits == 32 {
		last, name = 4, "uvarint"
	}
	var u uint64
	for i, b := range src {
		if i == last && b >= 1<<(bits-7*last) {
			return 0, nil, fmt.Errorf("%s overflows %d bits", name, bits)
		}
		u |= uint64(b&0x7f) << (7 * i & 63)
		if b < 0x80 {
			return int64(u>>1) ^ -int64(u&1), src[i+1:], nil
		}
	}
	return 0, nil, &ShortBufferError{Type: name}
}

func readVarint(src []byte) (int32, []byte, error) {
	n, src, err := readInt(src, 32)
	return int32(n), src, err
}

func readVarlong(src []byte) (int64, []byte, error) { return readInt(src, 64) }

func readUint32(src []byte) (uint32, []byte, error) {
	if len(src) < 4 {
		return 0, nil, &ShortBufferError{Type: "uint32", Need: 4, Have: len(src)}
	}
	u := uint32(src[0]) | uint32(src[1])<<8 | uint32(src[2])<<16 | uint32(src[3])<<24
	return u, src[4:], nil
}

func readUint64(src []byte) (uint64, []byte, error) {
	if len(src) < 8 {
		return 0, nil, &ShortBufferError{Type: "uint64", Need: 8, Have: len(src)}
	}
	u := uint64(src[0]) | uint64(src[1])<<8 | uint64(src[2])<<16 | uint64(src[3])<<24 |
		uint64(src[4])<<32 | uint64(src[5])<<40 | uint64(src[6])<<48 | uint64(src[7])<<56
	return u, src[8:], nil
}
