package avro

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// soeHeader returns the header of a single-object message, which the first call
// hashes. Read s.soe only through here, or you would race with that call. With
// sync.Once.Do in place of soeHashed, soeHeader would not inline, at 4ns for
// each AppendSingleObject. We set soeHashed inside the Once, after the header,
// so whoever sees it set sees the header.
func (s *Schema) soeHeader() *[10]byte {
	if !s.soeHashed.Load() {
		s.hashSOEHeader()
	}
	return &s.soe
}

func (s *Schema) hashSOEHeader() {
	s.soeOnce.Do(func() {
		s.soe[0] = 0xC3
		s.soe[1] = 0x01
		h := NewRabin()
		for p := range s.canonChunks() {
			h.Write(p)
		}
		binary.LittleEndian.PutUint64(s.soe[2:], h.Sum64())
		s.soeHashed.Store(true)
	})
}

// AppendSingleObject appends a Single Object Encoding of v to dst: 2-byte
// magic, 8-byte CRC-64-AVRO fingerprint, then the Avro binary payload.
func (s *Schema) AppendSingleObject(dst []byte, v any, opts ...Opt) ([]byte, error) {
	dst = append(dst, s.soeHeader()[:]...)
	return s.AppendEncode(dst, v, opts...)
}

// validateSOEHeader checks the length and the magic.
func validateSOEHeader(data []byte) error {
	if len(data) < 10 {
		return fmt.Errorf("avro: single-object encoding too short: need at least 10 bytes, have %d", len(data))
	}
	if data[0] != 0xC3 || data[1] != 0x01 {
		return fmt.Errorf("avro: invalid single-object encoding magic: got [%#x, %#x], want [0xc3, 0x01]", data[0], data[1])
	}
	return nil
}

// DecodeSingleObject decodes a Single Object Encoding message into v after
// verifying the magic and fingerprint match this schema. Decoding into v
// follows the rules of [Schema.Decode].
//
// For a schema returned by [Resolve], we also accept the writer's
// fingerprint, since single-object bytes carry the fingerprint of the schema
// that produced them. A message with the writer's fingerprint decodes through
// the resolution, and a message with the reader's fingerprint decodes as the
// reader schema decodes it.
func (s *Schema) DecodeSingleObject(data []byte, v any, opts ...Opt) ([]byte, error) {
	if err := validateSOEHeader(data); err != nil {
		return nil, err
	}
	header := [10]byte(data[:10])
	d := s
	if header == *s.soeHeader() {
		if s.resolveReader != nil {
			d = s.resolveReader
		}
	} else if !s.acceptsWriterSOE(header) {
		return nil, errors.New("avro: single-object encoding fingerprint mismatch")
	}
	return d.Decode(data[10:], v, opts...)
}

// acceptsWriterSOE reports whether header is that of the writer of a resolved
// schema, whose messages have it. We hash the writer only here, on the first
// such message.
func (s *Schema) acceptsWriterSOE(header [10]byte) bool {
	return s.resolveWriter != nil && header == *s.resolveWriter.soeHeader()
}

// SingleObjectFingerprint extracts the 8-byte CRC-64-AVRO fingerprint and
// returns the remaining payload.
func SingleObjectFingerprint(data []byte) (fp [8]byte, rest []byte, err error) {
	if err := validateSOEHeader(data); err != nil {
		return fp, nil, err
	}
	copy(fp[:], data[2:10])
	return fp, data[10:], nil
}
