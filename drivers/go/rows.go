package sprig

// Row format v1: the rows of a RowBatch, and a statement's parameters.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
)

// WireType is a column's type on the wire (ColumnType).
type WireType uint8

// The wire types.
const (
	Int8 WireType = iota + 1
	Int16
	Int32
	Int64
	UInt8
	UInt16
	UInt32
	UInt64
	Float32
	Float64
	Decimal
	Date
	Time
	DateTime
	Timestamp
	Year
	String
	Bytes
	JSON
	Bit
	Document
	Vector
	Geometry
)

var wireNames = [...]string{"", "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64",
	"Float32", "Float64", "Decimal", "Date", "Time", "DateTime", "Timestamp", "Year", "String", "Bytes", "Json",
	"Bit", "Document", "Vector", "Geometry"}

func (t WireType) String() string {
	if int(t) < len(wireNames) {
		return wireNames[t]
	}
	return fmt.Sprintf("WireType(%d)", uint8(t))
}

// DateValue is a DATE.
type DateValue struct {
	Year       uint16
	Month, Day uint8
}

// TimeValue is a TIME: a signed span up to 838:59:59.
type TimeValue struct {
	Negative             bool
	Days                 uint32
	Hour, Minute, Second uint8
	Micros               uint32
}

// DateTimeValue is a DATETIME or TIMESTAMP.
type DateTimeValue struct {
	Date                 DateValue
	Hour, Minute, Second uint8
	Micros               uint32
}

// DecimalValue is a DECIMAL's unscaled value; the column gives the scale.
type DecimalValue struct {
	Negative  bool
	Magnitude *big.Int
}

// Text writes the decimal with `scale` digits after the point.
func (d DecimalValue) Text(scale uint32) string {
	s := d.Magnitude.String()
	for uint32(len(s)) <= scale {
		s = "0" + s
	}
	if scale > 0 {
		s = s[:len(s)-int(scale)] + "." + s[len(s)-int(scale):]
	}
	if d.Negative && d.Magnitude.Sign() != 0 {
		s = "-" + s
	}
	return s
}

var errRows = errors.New("sprig: bad row data")

type rowReader struct{ b []byte }

func (r *rowReader) take(n int) ([]byte, error) {
	if n < 0 || len(r.b) < n {
		return nil, errRows
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v, nil
}

func (r *rowReader) varint() (uint64, error) {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		return 0, errRows
	}
	r.b = r.b[n:]
	return v, nil
}

func (r *rowReader) lenBytes() ([]byte, error) {
	n, err := r.varint()
	if err != nil {
		return nil, err
	}
	return r.take(int(n))
}

func (r *rowReader) date() (DateValue, error) {
	b, err := r.take(4)
	if err != nil {
		return DateValue{}, err
	}
	return DateValue{binary.LittleEndian.Uint16(b), b[2], b[3]}, nil
}

// value reads one non-NULL value of type t. Integers come back as int64 or
// uint64, floats as float32 or float64, then DecimalValue, DateValue,
// TimeValue, DateTimeValue, uint16 (YEAR), string (STRING, JSON), []byte
// (BYTES, BIT, DOCUMENT, GEOMETRY) and []float32 (VECTOR).
func (r *rowReader) value(t WireType) (any, error) {
	switch t {
	case Int8, Int16, Int32, Int64:
		n := map[WireType]int{Int8: 1, Int16: 2, Int32: 4, Int64: 8}[t]
		b, err := r.take(n)
		if err != nil {
			return nil, err
		}
		switch n {
		case 1:
			return int64(int8(b[0])), nil
		case 2:
			return int64(int16(binary.LittleEndian.Uint16(b))), nil
		case 4:
			return int64(int32(binary.LittleEndian.Uint32(b))), nil
		}
		return int64(binary.LittleEndian.Uint64(b)), nil
	case UInt8, UInt16, UInt32, UInt64:
		n := map[WireType]int{UInt8: 1, UInt16: 2, UInt32: 4, UInt64: 8}[t]
		b, err := r.take(n)
		if err != nil {
			return nil, err
		}
		var u uint64
		for i := n - 1; i >= 0; i-- {
			u = u<<8 | uint64(b[i])
		}
		return u, nil
	case Float32:
		b, err := r.take(4)
		if err != nil {
			return nil, err
		}
		return math.Float32frombits(binary.LittleEndian.Uint32(b)), nil
	case Float64:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
	case Decimal:
		h, err := r.take(1)
		if err != nil {
			return nil, err
		}
		mag, err := r.take(int(h[0] & 0x7f))
		if err != nil {
			return nil, err
		}
		be := make([]byte, len(mag))
		for i := range mag {
			be[len(mag)-1-i] = mag[i]
		}
		return DecimalValue{Negative: h[0]&0x80 != 0, Magnitude: new(big.Int).SetBytes(be)}, nil
	case Date:
		return r.date()
	case Time:
		b, err := r.take(12)
		if err != nil {
			return nil, err
		}
		return TimeValue{b[0] != 0, binary.LittleEndian.Uint32(b[1:]), b[5], b[6], b[7], binary.LittleEndian.Uint32(b[8:])}, nil
	case DateTime, Timestamp:
		d, err := r.date()
		if err != nil {
			return nil, err
		}
		b, err := r.take(7)
		if err != nil {
			return nil, err
		}
		return DateTimeValue{d, b[0], b[1], b[2], binary.LittleEndian.Uint32(b[3:])}, nil
	case Year:
		b, err := r.take(2)
		if err != nil {
			return nil, err
		}
		return binary.LittleEndian.Uint16(b), nil
	case String, JSON:
		b, err := r.lenBytes()
		return string(b), err
	case Bytes, Bit, Document, Geometry:
		b, err := r.lenBytes()
		return append([]byte(nil), b...), err
	case Vector:
		n, err := r.varint()
		if err != nil {
			return nil, err
		}
		b, err := r.take(int(n) * 4)
		if err != nil {
			return nil, err
		}
		v := make([]float32, n)
		for i := range v {
			v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
		}
		return v, nil
	}
	return nil, fmt.Errorf("sprig: unknown column type %d", t)
}

// decodeBatch reads a RowBatch body: rows of values (nil for NULL).
func decodeBatch(types []WireType, b []byte) ([][]any, error) {
	r := rowReader{b}
	n, err := r.varint()
	if err != nil {
		return nil, err
	}
	rows := make([][]any, 0, n)
	nb := (len(types) + 7) / 8
	for i := uint64(0); i < n; i++ {
		bitmap, err := r.take(nb)
		if err != nil {
			return nil, err
		}
		row := make([]any, len(types))
		for c, t := range types {
			if bitmap[c/8]&(1<<(c%8)) != 0 {
				continue
			}
			if row[c], err = r.value(t); err != nil {
				return nil, err
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// encodeParams writes one row of parameters and their types: int64 as
// INT64, uint64 as UINT64, float64 as FLOAT64, bool as INT64, string as
// STRING, []byte as BYTES, nil as a NULL typed STRING. Other values travel
// as their text.
func encodeParams(vals []any) (types []uint64, body []byte) {
	types = make([]uint64, len(vals))
	nb := (len(vals) + 7) / 8
	bitmap := make([]byte, nb)
	var data []byte
	for i, v := range vals {
		switch x := v.(type) {
		case nil:
			types[i] = uint64(String)
			bitmap[i/8] |= 1 << (i % 8)
		case int64:
			types[i] = uint64(Int64)
			data = binary.LittleEndian.AppendUint64(data, uint64(x))
		case uint64:
			types[i] = uint64(UInt64)
			data = binary.LittleEndian.AppendUint64(data, x)
		case float64:
			types[i] = uint64(Float64)
			data = binary.LittleEndian.AppendUint64(data, math.Float64bits(x))
		case bool:
			types[i] = uint64(Int64)
			var n uint64
			if x {
				n = 1
			}
			data = binary.LittleEndian.AppendUint64(data, n)
		case []byte:
			types[i] = uint64(Bytes)
			data = binary.AppendUvarint(data, uint64(len(x)))
			data = append(data, x...)
		case string:
			types[i] = uint64(String)
			data = binary.AppendUvarint(data, uint64(len(x)))
			data = append(data, x...)
		default:
			s := fmt.Sprint(x)
			types[i] = uint64(String)
			data = binary.AppendUvarint(data, uint64(len(s)))
			data = append(data, s...)
		}
	}
	body = binary.AppendUvarint(nil, 1)
	body = append(body, bitmap...)
	body = append(body, data...)
	return types, body
}

// Canonical writes v as the conformance suite does (its README, "Values").
func Canonical(v any, c Column) any {
	frac := func(us uint32) string {
		if c.Scale == 0 {
			return ""
		}
		return "." + fmt.Sprintf("%06d", us)[:min(int(c.Scale), 6)]
	}
	date := func(d DateValue) string { return fmt.Sprintf("%04d-%02d-%02d", d.Year, d.Month, d.Day) }
	switch x := v.(type) {
	case nil:
		return nil
	case int64:
		return fmt.Sprint(x)
	case uint64:
		return fmt.Sprint(x)
	case uint16:
		return fmt.Sprintf("%04d", x)
	case float32:
		return fmt.Sprintf("f32:%08x", math.Float32bits(x))
	case float64:
		return fmt.Sprintf("f64:%016x", math.Float64bits(x))
	case DecimalValue:
		return x.Text(c.Scale)
	case DateValue:
		return date(x)
	case DateTimeValue:
		return fmt.Sprintf("%s %02d:%02d:%02d%s", date(x.Date), x.Hour, x.Minute, x.Second, frac(x.Micros))
	case TimeValue:
		sign := ""
		if x.Negative {
			sign = "-"
		}
		return fmt.Sprintf("%s%02d:%02d:%02d%s", sign, uint64(x.Days)*24+uint64(x.Hour), x.Minute, x.Second, frac(x.Micros))
	case string:
		return x
	case []byte:
		return "0x" + fmt.Sprintf("%x", x)
	case []float32:
		out := make([]any, len(x))
		for i, f := range x {
			out[i] = fmt.Sprintf("f32:%08x", math.Float32bits(f))
		}
		return out
	}
	return fmt.Sprint(v)
}

var _ = strings.TrimSpace
