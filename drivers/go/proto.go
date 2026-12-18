package sprig

// The protobuf messages of the native protocol (package sprig.native.v1),
// encoded and decoded by hand: the driver needs no protobuf library.

import (
	"encoding/binary"
	"errors"
	"math"
)

var errTruncated = errors.New("sprig: a truncated protobuf message")

type pbWriter struct{ b []byte }

func (w *pbWriter) varint(v uint64)     { w.b = binary.AppendUvarint(w.b, v) }
func (w *pbWriter) tag(field, wire int) { w.varint(uint64(field<<3 | wire)) }

func (w *pbWriter) uint(field int, v uint64) {
	if v != 0 {
		w.tag(field, 0)
		w.varint(v)
	}
}

func (w *pbWriter) bool(field int, v bool) {
	if v {
		w.uint(field, 1)
	}
}

func (w *pbWriter) bytes(field int, v []byte) {
	if len(v) > 0 {
		w.tag(field, 2)
		w.varint(uint64(len(v)))
		w.b = append(w.b, v...)
	}
}

func (w *pbWriter) str(field int, v string) { w.bytes(field, []byte(v)) }

// message writes a nested message even when it is empty (a oneof's choice).
func (w *pbWriter) message(field int, v []byte) {
	w.tag(field, 2)
	w.varint(uint64(len(v)))
	w.b = append(w.b, v...)
}

func (w *pbWriter) packed(field int, vs []uint64) {
	if len(vs) == 0 {
		return
	}
	var p pbWriter
	for _, v := range vs {
		p.varint(v)
	}
	w.bytes(field, p.b)
}

// pbField is one decoded field: a varint, or bytes (length-delimited).
type pbField struct {
	num   int
	wire  int
	u     uint64
	bytes []byte
}

func pbFields(b []byte) ([]pbField, error) {
	var out []pbField
	for len(b) > 0 {
		key, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, errTruncated
		}
		b = b[n:]
		f := pbField{num: int(key >> 3), wire: int(key & 7)}
		switch f.wire {
		case 0:
			v, n := binary.Uvarint(b)
			if n <= 0 {
				return nil, errTruncated
			}
			f.u, b = v, b[n:]
		case 1:
			if len(b) < 8 {
				return nil, errTruncated
			}
			f.u, b = binary.LittleEndian.Uint64(b), b[8:]
		case 2:
			l, n := binary.Uvarint(b)
			if n <= 0 || uint64(len(b)-n) < l {
				return nil, errTruncated
			}
			f.bytes, b = b[n:n+int(l)], b[n+int(l):]
		case 5:
			if len(b) < 4 {
				return nil, errTruncated
			}
			f.u, b = uint64(binary.LittleEndian.Uint32(b)), b[4:]
		default:
			return nil, errors.New("sprig: an unknown protobuf wire type")
		}
		out = append(out, f)
	}
	return out, nil
}

func unpacked(f pbField) []uint64 {
	if f.wire == 0 {
		return []uint64{f.u}
	}
	var out []uint64
	b := f.bytes
	for len(b) > 0 {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			break
		}
		out, b = append(out, v), b[n:]
	}
	return out
}

// Hello is the client's first message.
type hello struct {
	minVersion, maxVersion uint32
	compression            []string
	driverName             string
	driverVersion          string
	attributes             map[string]string
}

func (h hello) encode() []byte {
	var w pbWriter
	w.uint(1, uint64(h.minVersion))
	w.uint(2, uint64(h.maxVersion))
	for _, c := range h.compression {
		w.message(3, []byte(c))
	}
	w.str(4, h.driverName)
	w.str(5, h.driverVersion)
	for k, v := range h.attributes {
		var e pbWriter
		e.str(1, k)
		e.str(2, v)
		w.message(6, e.b)
	}
	return w.b
}

type welcome struct {
	version            uint32
	compression        string
	serverVersion      string
	mechanisms         []string
	connectionID       uint64
	maxFrameBytes      uint32
	maxChannels        uint32
	maxPipelined       uint32
	initialWindowBytes uint32
}

func decodeWelcome(b []byte) (welcome, error) {
	var m welcome
	fs, err := pbFields(b)
	for _, f := range fs {
		switch f.num {
		case 1:
			m.version = uint32(f.u)
		case 2:
			m.compression = string(f.bytes)
		case 3:
			m.serverVersion = string(f.bytes)
		case 4:
			m.mechanisms = append(m.mechanisms, string(f.bytes))
		case 5:
			m.connectionID = f.u
		case 6:
			m.maxFrameBytes = uint32(f.u)
		case 7:
			m.maxChannels = uint32(f.u)
		case 8:
			m.maxPipelined = uint32(f.u)
		case 9:
			m.initialWindowBytes = uint32(f.u)
		}
	}
	return m, err
}

func encodeAuthStart(mechanism, login string, payload []byte) []byte {
	var w pbWriter
	w.str(1, mechanism)
	w.str(2, login)
	w.bytes(3, payload)
	return w.b
}

// payloadOf reads field 1 (AuthChallenge, AuthResponse, AuthOk's payload).
func payloadOf(b []byte) ([]byte, error) {
	fs, err := pbFields(b)
	for _, f := range fs {
		if f.num == 1 {
			return f.bytes, err
		}
	}
	return nil, err
}

func encodePayload(p []byte) []byte {
	var w pbWriter
	w.bytes(1, p)
	return w.b
}

type authOk struct {
	payload            []byte
	tenant, user, host string
}

func decodeAuthOk(b []byte) (authOk, error) {
	var m authOk
	fs, err := pbFields(b)
	for _, f := range fs {
		switch f.num {
		case 1:
			m.payload = f.bytes
		case 2:
			m.tenant = string(f.bytes)
		case 3:
			m.user = string(f.bytes)
		case 4:
			m.host = string(f.bytes)
		}
	}
	return m, err
}

// sqlRequest is SqlRequest: one of query, prepare, execute or close.
type sqlRequest struct {
	op         int // 1 query, 2 prepare, 3 execute, 4 close
	text       string
	statement  uint32
	paramTypes []uint64
	params     []byte
	scales     []uint64
}

// request is Request.
type request struct {
	openChannel  *openChannel
	closeChannel *uint32
	sql          *sqlRequest
	layout       bool
	rywToken     []byte
	maxRows      uint64
	maxBytes     uint64
	deadlineMs   uint32
}

type openChannel struct {
	channel  uint32
	database string
	space    string
}

func (r request) encode() []byte {
	var w pbWriter
	switch {
	case r.openChannel != nil:
		var o pbWriter
		o.uint(1, uint64(r.openChannel.channel))
		o.str(2, r.openChannel.database)
		o.str(3, r.openChannel.space)
		w.message(1, o.b)
	case r.closeChannel != nil:
		var c pbWriter
		c.uint(1, uint64(*r.closeChannel))
		w.message(2, c.b)
	case r.sql != nil:
		var s pbWriter
		q := r.sql
		switch q.op {
		case 1, 2:
			s.message(q.op, []byte(q.text))
		case 3, 4:
			s.tag(q.op, 0)
			s.varint(uint64(q.statement))
		}
		s.packed(5, q.paramTypes)
		s.bytes(6, q.params)
		s.packed(7, q.scales)
		w.message(3, s.b)
	case r.layout:
		// LayoutRequest is empty: the oneof's choice alone (SE2496).
		w.message(4, nil)
	}
	if len(r.rywToken) > 0 {
		var o pbWriter
		o.bytes(3, r.rywToken)
		w.message(10, o.b)
	}
	w.uint(11, r.maxRows)
	w.uint(12, r.maxBytes)
	w.uint(13, uint64(r.deadlineMs))
	return w.b
}

// Column is a result column.
type Column struct {
	Name          string
	OriginalName  string
	Table         string
	Database      string
	Type          WireType
	SQLType       string
	Scale         uint32
	Collation     string
	Nullable      bool
	PrimaryKey    bool
	AutoIncrement bool
}

func decodeColumn(b []byte) (Column, error) {
	var c Column
	fs, err := pbFields(b)
	for _, f := range fs {
		switch f.num {
		case 1:
			c.Name = string(f.bytes)
		case 2:
			c.OriginalName = string(f.bytes)
		case 3:
			c.Table = string(f.bytes)
		case 4:
			c.Database = string(f.bytes)
		case 5:
			c.Type = WireType(f.u)
		case 6:
			c.SQLType = string(f.bytes)
		case 7:
			c.Scale = uint32(f.u)
		case 8:
			c.Collation = string(f.bytes)
		case 9:
			c.Nullable = f.u != 0
		case 10:
			c.PrimaryKey = f.u != 0
		case 11:
			c.AutoIncrement = f.u != 0
		}
	}
	return c, err
}

func decodeResultHeader(b []byte) (cols, params []Column, err error) {
	fs, err := pbFields(b)
	for _, f := range fs {
		c, e := decodeColumn(f.bytes)
		if e != nil {
			return nil, nil, e
		}
		switch f.num {
		case 1:
			cols = append(cols, c)
		case 2:
			params = append(params, c)
		}
	}
	return cols, params, err
}

type done struct {
	affectedRows  uint64
	lastInsertID  uint64
	warnings      uint32
	statementID   uint32
	rywToken      []byte
	commitTs      uint64
	cancelled     bool
	inTransaction bool
	moreResults   bool
	truncated     bool
}

func decodeDone(b []byte) (done, error) {
	var d done
	fs, err := pbFields(b)
	for _, f := range fs {
		switch f.num {
		case 1:
			d.affectedRows = f.u
		case 2:
			d.lastInsertID = f.u
		case 3:
			d.warnings = uint32(f.u)
		case 4:
			d.statementID = uint32(f.u)
		case 5:
			d.rywToken = append([]byte(nil), f.bytes...)
		case 6:
			d.commitTs = f.u
		case 7:
			d.cancelled = f.u != 0
		case 8:
			d.inTransaction = f.u != 0
		case 9:
			d.moreResults = f.u != 0
		case 10:
			d.truncated = f.u != 0
		}
	}
	return d, err
}

func decodeError(b []byte) *Error {
	e := &Error{}
	fs, _ := pbFields(b)
	for _, f := range fs {
		switch f.num {
		case 1:
			e.Code = uint32(f.u)
		case 2:
			e.Name = string(f.bytes)
		case 3:
			e.SQLState = string(f.bytes)
		case 4:
			e.Message = string(f.bytes)
		case 5:
			e.Retryable = f.u != 0
		case 6:
			e.RetryAfterMs = uint32(f.u)
		case 7:
			e.Leader = string(f.bytes)
		}
	}
	return e
}

func decodeGoaway(b []byte) *Error {
	fs, _ := pbFields(b)
	for _, f := range fs {
		if f.num == 1 {
			return decodeError(f.bytes)
		}
	}
	return nil
}

// Layout is where the server says the tenant's data is served (frame kind
// 128, the answer to a layout request; SE2496): Node is the answering node's
// native host:port, Units the tenant's unit first. No units: any node
// serves the tenant, stay where you are.
type Layout struct {
	Node  string
	Units []UnitLayout
}

// UnitLayout is one unit's leader (empty during an election), voting
// copies and read copies, as native host:port.
type UnitLayout struct {
	Unit     uint64
	Leader   string
	Voters   []string
	Learners []string
}

func decodeLayout(b []byte) (*Layout, error) {
	l := &Layout{}
	fs, err := pbFields(b)
	if err != nil {
		return nil, err
	}
	for _, f := range fs {
		switch f.num {
		case 1:
			l.Node = string(f.bytes)
		case 2:
			u := UnitLayout{}
			us, err := pbFields(f.bytes)
			if err != nil {
				return nil, err
			}
			for _, x := range us {
				switch x.num {
				case 1:
					u.Unit = x.u
				case 2:
					u.Leader = string(x.bytes)
				case 3:
					u.Voters = append(u.Voters, string(x.bytes))
				case 4:
					u.Learners = append(u.Learners, string(x.bytes))
				}
			}
			l.Units = append(l.Units, u)
		}
	}
	return l, nil
}

func encodeCredit(n uint32) []byte {
	var w pbWriter
	w.uint(1, uint64(n))
	return w.b
}

func encodePing(v uint64) []byte {
	var w pbWriter
	w.uint(1, v)
	return w.b
}

var _ = math.Float32frombits
