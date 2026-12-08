// Package orderlog contains two designs for a durable, append-only order log.
//
// Both designs keep the same contract: Append returns only after the order
// has been written to the log file and the file has been synced with fsync.
// They differ only in how many orders share one write and one fsync.
package orderlog

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

// Order is one customer order as it is written to the log.
type Order struct {
	ID         uint64 `json:"id"`
	CustomerID uint32 `json:"customer_id"`
	SKU        uint32 `json:"sku"`
	Quantity   uint32 `json:"quantity"`
	PriceCents uint64 `json:"price_cents"`
	CreatedAt  int64  `json:"created_at_unix_nano"`
}

// Format selects how records are encoded on disk.
type Format int

const (
	// JSON writes one JSON object per line.
	JSON Format = iota
	// Binary writes fixed-size records protected by a CRC-32C checksum.
	Binary
)

func (f Format) String() string {
	switch f {
	case JSON:
		return "json"
	case Binary:
		return "binary"
	default:
		return fmt.Sprintf("format(%d)", int(f))
	}
}

const binaryPayloadSize = 8 + 4 + 4 + 4 + 8 + 8

// BinaryRecordSize is the size of one binary record: checksum plus payload.
const BinaryRecordSize = 4 + binaryPayloadSize

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt reports a record that fails its checksum or cannot be decoded.
var ErrCorrupt = errors.New("orderlog: corrupt record")

// Encode appends the encoded form of o to dst and returns the extended slice.
func Encode(dst []byte, o Order, f Format) ([]byte, error) {
	switch f {
	case JSON:
		b, err := json.Marshal(o)
		if err != nil {
			return dst, err
		}
		dst = append(dst, b...)
		return append(dst, '\n'), nil
	case Binary:
		var rec [BinaryRecordSize]byte
		p := rec[4:]
		binary.LittleEndian.PutUint64(p[0:8], o.ID)
		binary.LittleEndian.PutUint32(p[8:12], o.CustomerID)
		binary.LittleEndian.PutUint32(p[12:16], o.SKU)
		binary.LittleEndian.PutUint32(p[16:20], o.Quantity)
		binary.LittleEndian.PutUint64(p[20:28], o.PriceCents)
		binary.LittleEndian.PutUint64(p[28:36], uint64(o.CreatedAt))
		binary.LittleEndian.PutUint32(rec[0:4], crc32.Checksum(p, castagnoli))
		return append(dst, rec[:]...), nil
	default:
		return dst, fmt.Errorf("orderlog: unknown format %v", f)
	}
}

// Decode reads every record from r. If a trailing record is torn or fails
// validation, Decode returns the valid prefix decoded so far together with an
// error wrapping ErrCorrupt so a reader can recover up to the last good record.
func Decode(r io.Reader, f Format) ([]Order, error) {
	switch f {
	case JSON:
		var orders []Order
		sc := bufio.NewScanner(r)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for line := 1; sc.Scan(); line++ {
			var o Order
			if err := json.Unmarshal(sc.Bytes(), &o); err != nil {
				return orders, fmt.Errorf("%w: line %d: %v", ErrCorrupt, line, err)
			}
			orders = append(orders, o)
		}
		return orders, sc.Err()
	case Binary:
		var orders []Order
		br := bufio.NewReader(r)
		var rec [BinaryRecordSize]byte
		for n := 0; ; n++ {
			_, err := io.ReadFull(br, rec[:])
			if err == io.EOF {
				return orders, nil
			}
			if err != nil {
				return orders, fmt.Errorf("%w: record %d: %v", ErrCorrupt, n, err)
			}
			p := rec[4:]
			if crc32.Checksum(p, castagnoli) != binary.LittleEndian.Uint32(rec[0:4]) {
				return orders, fmt.Errorf("%w: record %d: checksum mismatch", ErrCorrupt, n)
			}
			orders = append(orders, Order{
				ID:         binary.LittleEndian.Uint64(p[0:8]),
				CustomerID: binary.LittleEndian.Uint32(p[8:12]),
				SKU:        binary.LittleEndian.Uint32(p[12:16]),
				Quantity:   binary.LittleEndian.Uint32(p[16:20]),
				PriceCents: binary.LittleEndian.Uint64(p[20:28]),
				CreatedAt:  int64(binary.LittleEndian.Uint64(p[28:36])),
			})
		}
	default:
		return nil, fmt.Errorf("orderlog: unknown format %v", f)
	}
}

// ReadFile decodes every record in the log file at path. On a torn or corrupt
// tail, it returns the valid prefix and an error wrapping ErrCorrupt.
func ReadFile(path string, f Format) ([]Order, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return Decode(file, f)
}
