package avro

import (
	"math"
	"reflect"
	"unsafe"
)

// promotion returns one value of the writer's type as the reader's type has it
// on the wire, and the rest of src. buf is for a number that changes.
type promotion func(src []byte, buf *[8]byte) (value, rest []byte, err error)

// promotions has the spec's promotions, as writer>reader. We round an integer
// that a float cannot store exactly, as Java, fastavro, and hamba do, since
// your schema asks for a float. A decode of a long into a Go float64 is
// stricter, since there only your Go type asks for one.
var promotions = map[string]promotion{
	"int>long":     promoteSame(skipInt),
	"string>bytes": promoteSame(skipBytes),
	"bytes>string": promoteSame(skipBytes),

	"int>float":    promoteNumber(readVarint, func(n int32) float32 { return float32(n) }),
	"int>double":   promoteNumber(readVarint, func(n int32) float64 { return float64(n) }),
	"long>float":   promoteNumber(readVarlong, func(n int64) float32 { return float32(n) }),
	"long>double":  promoteNumber(readVarlong, func(n int64) float64 { return float64(n) }),
	"float>double": promoteNumber(readUint32, func(u uint32) float64 { return float64(math.Float32frombits(u)) }),
}

func promoteSame(skip skipfn) promotion {
	return func(src []byte, _ *[8]byte) (value, rest []byte, err error) {
		if rest, err = skip(src, nil); err != nil {
			return nil, nil, err
		}
		return src[:len(src)-len(rest)], rest, nil
	}
}

func promoteNumber[W int32 | int64 | uint32, R float32 | float64](read func([]byte) (W, []byte, error), conv func(W) R) promotion {
	return func(src []byte, buf *[8]byte) (value, rest []byte, err error) {
		n, rest, err := read(src)
		if err != nil {
			return nil, nil, err
		}
		if f := conv(n); unsafe.Sizeof(f) == 4 {
			return appendUint32(buf[:0], math.Float32bits(float32(f))), rest, nil
		} else {
			return appendUint64(buf[:0], math.Float64bits(float64(f))), rest, nil
		}
	}
}

// deser returns a decoder that runs p and then `to`, the reader's own decoder,
// so that logical types and CustomTypes work.
func (p promotion) deser(to deserfn) deserfn {
	return func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
		value, rest, err := p(src, &sl.promoted)
		if err != nil {
			return nil, err
		}
		if _, err := to(value, v, sl); err != nil {
			return nil, err
		}
		return rest, nil
	}
}
