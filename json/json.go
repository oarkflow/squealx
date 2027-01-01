// Package json is a lightweight, fast, drop-in replacement for
// encoding/json. Same API surface for the common cases:
//
//	Marshal, Unmarshal, MarshalIndent, Valid, Compact, Indent,
//	HTMLEscape, Encoder, Decoder, RawMessage, Number,
//	Marshaler, Unmarshaler, SyntaxError, UnmarshalTypeError,
//	InvalidUnmarshalError, MarshalerError
//
// Fast paths avoid reflection for maps, slices, and primitives;
// structs use cached field metadata. Marshal buffers are pooled.
package json

import (
	"bytes"
	"encoding"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"sync"
	"unicode/utf8"
	"unsafe"
)

// Marshaler is implemented by types that marshal themselves.
type Marshaler interface{ MarshalJSON() ([]byte, error) }

// Unmarshaler is implemented by types that unmarshal themselves.
type Unmarshaler interface{ UnmarshalJSON([]byte) error }

// Appender is implemented by types that append their JSON encoding directly into dst.
type Appender interface{ AppendJSON([]byte) ([]byte, error) }

// Token holds a value of one of the JSON token types (Delim, bool, float64, Number, string, nil).
type Token any

// Delim is a JSON delimiter ('[', ']', '{', '}').
type Delim rune

func (d Delim) String() string { return string(d) }

// RawMessage is a raw encoded JSON value.
type RawMessage []byte

func (m RawMessage) MarshalJSON() ([]byte, error) {
	if m == nil {
		return []byte("null"), nil
	}
	return m, nil
}
func (m *RawMessage) UnmarshalJSON(data []byte) error {
	if m == nil {
		return errors.New("json: UnmarshalJSON on nil RawMessage")
	}
	*m = append((*m)[:0], data...)
	return nil
}

// Number is a JSON number literal.
type Number string

// UnsupportedValueError describes a value that cannot be represented as JSON.
type UnsupportedValueError struct {
	Value reflect.Value
	Str   string
}

func (e *UnsupportedValueError) Error() string { return "json: unsupported value: " + e.Str }

// UnsupportedTypeError is returned by Marshal when attempting to encode an unsupported value type.
type UnsupportedTypeError struct{ Type reflect.Type }

func (e *UnsupportedTypeError) Error() string { return "json: unsupported type: " + e.Type.String() }

// InvalidUTF8Error is kept for API compatibility; invalid UTF-8 is replaced with U+FFFD when encoding.
//
// Deprecated: never returned.
type InvalidUTF8Error struct{ S string }

func (e *InvalidUTF8Error) Error() string {
	return "json: invalid UTF-8 in string: " + strconv.Quote(e.S)
}

// UnmarshalFieldError is kept for API compatibility and is never returned.
//
// Deprecated: never returned.
type UnmarshalFieldError struct {
	Key   string
	Type  reflect.Type
	Field reflect.StructField
}

func (e *UnmarshalFieldError) Error() string {
	return "json: cannot unmarshal object key " + strconv.Quote(e.Key) + " into unexported field " + e.Field.Name + " of type " + e.Type.String()
}

func unsupportedFloat(f float64) error {
	return &UnsupportedValueError{Str: strconv.FormatFloat(f, 'g', -1, 64)}
}

func (n Number) String() string { return string(n) }
func (n Number) Int64() (int64, error) {
	return strconv.ParseInt(string(n), 10, 64)
}
func (n Number) Float64() (float64, error) {
	return strconv.ParseFloat(string(n), 64)
}

// SyntaxError describes a JSON syntax error.
type SyntaxError struct {
	msg    string
	Offset int64
}

func (e *SyntaxError) Error() string { return e.msg }

// UnmarshalTypeError describes a type mismatch.
type UnmarshalTypeError struct {
	Value  string
	Type   reflect.Type
	Offset int64
	Struct string
	Field  string
}

func (e *UnmarshalTypeError) Error() string {
	if e.Struct != "" || e.Field != "" {
		return "json: cannot unmarshal " + e.Value + " into Go struct field " +
			e.Struct + "." + e.Field + " of type " + e.Type.String()
	}
	return "json: cannot unmarshal " + e.Value + " into Go value of type " + e.Type.String()
}

// InvalidUnmarshalError describes an invalid Unmarshal target.
type InvalidUnmarshalError struct{ Type reflect.Type }

func (e *InvalidUnmarshalError) Error() string {
	if e.Type == nil {
		return "json: Unmarshal(nil)"
	}
	if e.Type.Kind() != reflect.Pointer {
		return "json: Unmarshal(non-pointer " + e.Type.String() + ")"
	}
	return "json: Unmarshal(nil " + e.Type.String() + ")"
}

// MarshalerError wraps an error from MarshalJSON.
type MarshalerError struct {
	Type reflect.Type
	Err  error
}

func (e *MarshalerError) Error() string {
	return "json: error calling MarshalJSON for type " + e.Type.String() + ": " + e.Err.Error()
}
func (e *MarshalerError) Unwrap() error { return e.Err }

var bufPool = sync.Pool{New: func() any {
	b := make([]byte, 0, 512)
	return &b
}}

// Buffers up to this size are reused across calls. sync.Pool releases idle
// buffers at GC, so large ones do not stay resident.
const maxPooledBufferSize = 8 << 20

// Marshal returns the JSON encoding of v.
func Marshal(v any) ([]byte, error) {
	bp := bufPool.Get().(*[]byte)
	buf := (*bp)[:0]
	buf, err := appendAny(buf, v, flagHTML)
	if err != nil {
		if cap(buf) <= maxPooledBufferSize {
			*bp = buf
			bufPool.Put(bp)
		}
		return nil, err
	}
	out := make([]byte, len(buf))
	copy(out, buf)
	if cap(buf) <= maxPooledBufferSize {
		*bp = buf
		bufPool.Put(bp)
	}
	return out, nil
}

// MarshalAppend appends the JSON encoding of v to buf (zero alloc
// when buf has capacity). Not in stdlib; the fast path.
func MarshalAppend(buf []byte, v any) ([]byte, error) {
	return appendAny(buf, v, flagHTML)
}

func appendAny(buf []byte, v any, escapeHTML encFlags) ([]byte, error) {
	escapeHTML &^= flagAddr // the dynamic value inside an interface is never addressable
	switch t := v.(type) {
	case nil:
		return append(buf, "null"...), nil
	case string:
		return appendString(buf, t, escapeHTML), nil
	case bool:
		return strconv.AppendBool(buf, t), nil
	case int:
		return strconv.AppendInt(buf, int64(t), 10), nil
	case int64:
		return strconv.AppendInt(buf, t, 10), nil
	case float64:
		if math.IsInf(t, 0) || math.IsNaN(t) {
			return buf, unsupportedFloat(t)
		}
		return appendFloat(buf, t), nil
	case float32:
		if math.IsInf(float64(t), 0) || math.IsNaN(float64(t)) {
			return buf, unsupportedFloat(float64(t))
		}
		return appendFloatBits(buf, float64(t), 32), nil
	case uint64:
		return strconv.AppendUint(buf, t, 10), nil
	case uint:
		return strconv.AppendUint(buf, uint64(t), 10), nil
	case Number:
		if t == "" {
			return append(buf, '0'), nil
		}
		if scanJSONNumberString(string(t), 0) != len(t) {
			return buf, errors.New("json: invalid number literal " + strconv.Quote(string(t)))
		}
		return append(buf, string(t)...), nil
	case RawMessage:
		if t == nil {
			return append(buf, "null"...), nil
		}
		if err := validateMarshaled(t); err != nil {
			return buf, &MarshalerError{Type: reflect.TypeOf(t), Err: err}
		}
		return appendMarshaled(buf, t, escapeHTML), nil
	case []byte:
		if t == nil {
			return append(buf, "null"...), nil
		}
		return appendBase64(buf, t), nil
	case map[string]any:
		if t == nil {
			return append(buf, "null"...), nil
		}
		deeper, err := escapeHTML.enter()
		if err != nil {
			return buf, err
		}
		return appendMapAny(buf, t, deeper)
	case []any:
		if t == nil {
			return append(buf, "null"...), nil
		}
		escapeHTML, err := escapeHTML.enter()
		if err != nil {
			return buf, err
		}
		buf = append(buf, '[')
		for i, e := range t {
			if i > 0 {
				buf = append(buf, ',')
			}
			var err error
			buf, err = appendAny(buf, e, escapeHTML)
			if err != nil {
				return buf, err
			}
		}
		return append(buf, ']'), nil
	case []string:
		if t == nil {
			return append(buf, "null"...), nil
		}
		buf = append(buf, '[')
		for i, e := range t {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = appendString(buf, e, escapeHTML)
		}
		return append(buf, ']'), nil
	case []int:
		if t == nil {
			return append(buf, "null"...), nil
		}
		buf = append(buf, '[')
		for i, e := range t {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = strconv.AppendInt(buf, int64(e), 10)
		}
		return append(buf, ']'), nil
	case map[string]string:
		if t == nil {
			return append(buf, "null"...), nil
		}
		return appendMapString(buf, t, escapeHTML), nil
	case Appender:
		if isNilInterface(t) {
			return append(buf, "null"...), nil
		}
		out, err := t.AppendJSON(buf)
		if err != nil {
			return buf, &MarshalerError{Type: reflect.TypeOf(t), Err: err}
		}
		return out, nil
	case Marshaler:
		if m, ok := t.(*RawMessage); ok && (m == nil || *m == nil) {
			return append(buf, "null"...), nil
		}
		if isNilInterface(t) {
			return append(buf, "null"...), nil
		}
		b, err := t.MarshalJSON()
		if err != nil {
			return buf, &MarshalerError{Type: reflect.TypeOf(t), Err: err}
		}
		if err := validateMarshaled(b); err != nil {
			return buf, &MarshalerError{Type: reflect.TypeOf(t), Err: err}
		}
		return appendMarshaled(buf, b, escapeHTML), nil
	case encoding.TextMarshaler:
		if isNilInterface(t) {
			return append(buf, "null"...), nil
		}
		b, err := t.MarshalText()
		if err != nil {
			return buf, &MarshalerError{Type: reflect.TypeOf(t), Err: err}
		}
		return appendStringBytes(buf, b, escapeHTML), nil
	}
	return appendViaType(buf, v, escapeHTML)
}

var typeEncoderCache sync.Map // reflect.Type -> encFunc

func typeEncoder(t reflect.Type) encFunc {
	if f, ok := typeEncoderCache.Load(t); ok {
		return f.(encFunc)
	}
	f, _ := typeEncoderCache.LoadOrStore(t, compileEncoder(t))
	return f.(encFunc)
}

// appendViaType encodes the dynamic value of v with the encoder compiled for
// its type, addressing the value inside the interface without copying it.
func appendViaType(buf []byte, v any, escapeHTML encFlags) ([]byte, error) {
	rt := reflect.TypeOf(v)
	e := (*eface)(unsafe.Pointer(&v))
	p := e.data
	if isDirectIfaceType(rt) {
		// Pointer-shaped values live in the interface word itself.
		p = unsafe.Pointer(&e.data)
	}
	return typeEncoder(rt)(buf, p, escapeHTML)
}

// MarshalIndent is like Marshal but indents the output.
func MarshalIndent(v any, prefix, indent string) ([]byte, error) {
	b, err := Marshal(v)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if err := Indent(&out, b, prefix, indent); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func appendValue(buf []byte, v reflect.Value, escapeHTML encFlags) ([]byte, error) {
	if !v.IsValid() {
		return append(buf, "null"...), nil
	}
	escapeHTML, err := escapeHTML.enter()
	if err != nil {
		return buf, err
	}
	if escapeHTML.addr() && v.CanAddr() && v.CanInterface() && v.Kind() != reflect.Pointer && v.Kind() != reflect.Interface && !typeImplementsMarshaler(v.Type()) {
		// Addressable value whose pointer type has the marshaler method.
		pt := reflect.PointerTo(v.Type())
		if typeImplementsMarshaler(pt) {
			b, err := v.Addr().Interface().(Marshaler).MarshalJSON()
			if err == nil {
				err = validateMarshaled(b)
			}
			if err != nil {
				return buf, &MarshalerError{Type: pt, Err: err}
			}
			return appendMarshaled(buf, b, escapeHTML), nil
		}
		if !typeImplementsTextMarshaler(v.Type()) && typeImplementsTextMarshaler(pt) {
			b, err := v.Addr().Interface().(encoding.TextMarshaler).MarshalText()
			if err != nil {
				return buf, &MarshalerError{Type: pt, Err: err}
			}
			return appendStringBytes(buf, b, escapeHTML), nil
		}
	}
	if v.CanInterface() && typeImplementsMarshaler(v.Type()) {
		if m, ok := v.Interface().(Marshaler); ok {
			if v.Kind() == reflect.Pointer && v.IsNil() {
				return append(buf, "null"...), nil
			}
			b, err := m.MarshalJSON()
			if err != nil {
				return buf, &MarshalerError{Type: v.Type(), Err: err}
			}
			if err := validateMarshaled(b); err != nil {
				return buf, &MarshalerError{Type: v.Type(), Err: err}
			}
			return appendMarshaled(buf, b, escapeHTML), nil
		}
	}
	if v.CanInterface() && typeImplementsTextMarshaler(v.Type()) {
		if tm, ok := v.Interface().(encoding.TextMarshaler); ok {
			if v.Kind() == reflect.Pointer && v.IsNil() {
				return append(buf, "null"...), nil
			}
			b, err := tm.MarshalText()
			if err != nil {
				return buf, &MarshalerError{Type: v.Type(), Err: err}
			}
			return appendStringBytes(buf, b, escapeHTML), nil
		}
	}
	switch v.Kind() {
	case reflect.Bool:
		return strconv.AppendBool(buf, v.Bool()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.AppendInt(buf, v.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.AppendUint(buf, v.Uint(), 10), nil
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsInf(f, 0) || math.IsNaN(f) {
			return buf, unsupportedFloat(f)
		}
		return appendFloatBits(buf, f, v.Type().Bits()), nil
	case reflect.String:
		if isNumberType(v.Type()) {
			s := v.String()
			if s == "" {
				return append(buf, '0'), nil
			}
			if scanJSONNumber([]byte(s), 0) != len(s) {
				return buf, errors.New("json: invalid number literal " + strconv.Quote(s))
			}
			return append(buf, s...), nil
		}
		return appendString(buf, v.String(), escapeHTML), nil
	case reflect.Pointer:
		if v.IsNil() {
			return append(buf, "null"...), nil
		}
		return appendValue(buf, v.Elem(), escapeHTML|flagAddr)
	case reflect.Interface:
		if v.IsNil() {
			return append(buf, "null"...), nil
		}
		return appendValue(buf, v.Elem(), escapeHTML&^flagAddr)
	case reflect.Map:
		if v.IsNil() {
			return append(buf, "null"...), nil
		}
		if !validMapKeyEncType(v.Type().Key()) {
			return buf, &UnsupportedTypeError{Type: v.Type()}
		}
		keys := v.MapKeys()
		names := make([]string, len(keys))
		for i, k := range keys {
			name, err := mapKeyName(k)
			if err != nil {
				return buf, err
			}
			names[i] = name
		}
		sort.Sort(&keyedValues{names: names, keys: keys})
		buf = append(buf, '{')
		for i, k := range keys {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = appendString(buf, names[i], escapeHTML)
			buf = append(buf, ':')
			var err error
			mv := v.MapIndex(k)
			if mv.Kind() == reflect.Interface && !mv.IsNil() {
				buf, err = appendAny(buf, mv.Elem().Interface(), escapeHTML)
			} else {
				buf, err = appendValue(buf, mv, escapeHTML&^flagAddr)
			}
			if err != nil {
				return buf, err
			}
		}
		return append(buf, '}'), nil
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			return append(buf, "null"...), nil
		}
		if v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 {
			return appendBase64(buf, v.Bytes()), nil
		}
		buf = append(buf, '[')
		for i := 0; i < v.Len(); i++ {
			if i > 0 {
				buf = append(buf, ',')
			}
			var err error
			elemFlags := escapeHTML
			if v.Kind() == reflect.Slice {
				elemFlags |= flagAddr // slice elements are addressable
			}
			buf, err = appendValue(buf, v.Index(i), elemFlags)
			if err != nil {
				return buf, err
			}
		}
		return append(buf, ']'), nil
	case reflect.Struct:
		var p unsafe.Pointer
		if v.CanAddr() {
			p = v.Addr().UnsafePointer()
		} else {
			c := reflect.New(v.Type())
			c.Elem().Set(v)
			p = c.UnsafePointer()
		}
		return appendCompiledStruct(buf, getCompiledStruct(v.Type()), p, escapeHTML)
	}
	return buf, &UnsupportedTypeError{Type: v.Type()}
}

var numberType = reflect.TypeOf(Number(""))

// appendMarshaled appends the (already validated) output of a Marshaler the
// way encoding/json does: compacted, and with <, >, & and U+2028/U+2029
// escaped when HTML escaping is on. Output that is already compact and needs
// no escaping is appended as is.
func appendMarshaled(buf, b []byte, escapeHTML encFlags) []byte {
	html := escapeHTML.html()
	clean := true
	inStr := false
scan:
	for i := 0; i < len(b); i++ {
		c := b[i]
		switch {
		case inStr:
			switch c {
			case '\\':
				i++
			case '"':
				inStr = false
			case '<', '>', '&', 0xE2:
				if html {
					clean = false
					break scan
				}
			}
		case c == '"':
			inStr = true
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			clean = false
			break scan
		}
	}
	if clean {
		return append(buf, b...)
	}
	var tmp bytes.Buffer
	if err := Compact(&tmp, b); err != nil {
		return append(buf, b...)
	}
	if !html {
		return append(buf, tmp.Bytes()...)
	}
	var out bytes.Buffer
	HTMLEscape(&out, tmp.Bytes())
	return append(buf, out.Bytes()...)
}

// validMapKeyEncType reports whether map keys of this type can be encoded:
// strings, integers, or types implementing encoding.TextMarshaler.
func validMapKeyEncType(kt reflect.Type) bool {
	switch kt.Kind() {
	case reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return true
	}
	return kt.Implements(textMarshalerType)
}

// mapKeyName renders a map key the way encoding/json does.
func mapKeyName(k reflect.Value) (string, error) {
	if k.Kind() == reflect.String {
		return k.String(), nil
	}
	if k.Type().Implements(textMarshalerType) {
		if k.Kind() == reflect.Pointer && k.IsNil() {
			return "", nil
		}
		b, err := k.Interface().(encoding.TextMarshaler).MarshalText()
		return string(b), err
	}
	switch k.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(k.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(k.Uint(), 10), nil
	}
	return "", &UnsupportedTypeError{Type: k.Type()}
}

type keyedValues struct {
	names []string
	keys  []reflect.Value
}

func (s *keyedValues) Len() int           { return len(s.names) }
func (s *keyedValues) Less(i, j int) bool { return s.names[i] < s.names[j] }
func (s *keyedValues) Swap(i, j int) {
	s.names[i], s.names[j] = s.names[j], s.names[i]
	s.keys[i], s.keys[j] = s.keys[j], s.keys[i]
}

var textMarshalerType = reflect.TypeOf((*encoding.TextMarshaler)(nil)).Elem()
var textMarshalerCache sync.Map

func typeImplementsTextMarshaler(t reflect.Type) bool {
	if v, ok := textMarshalerCache.Load(t); ok {
		return v.(bool)
	}
	ok := t.Implements(textMarshalerType)
	textMarshalerCache.Store(t, ok)
	return ok
}

var marshalerType = reflect.TypeOf((*Marshaler)(nil)).Elem()
var marshalerCache sync.Map

func typeImplementsMarshaler(t reflect.Type) bool {
	if v, ok := marshalerCache.Load(t); ok {
		return v.(bool)
	}
	ok := t.Implements(marshalerType)
	marshalerCache.Store(t, ok)
	return ok
}

func appendFloat(buf []byte, f float64) []byte { return appendFloatBits(buf, f, 64) }

func appendFloatBits(buf []byte, f float64, bits int) []byte {
	if bits == 64 || float64(float32(f)) == f {
		// Integer-valued floats below 2^53 print exactly like their integer.
		if f >= -(1<<53) && f <= 1<<53 && f == math.Trunc(f) && (f != 0 || !math.Signbit(f)) && (bits == 64 || (f >= -(1<<24) && f <= 1<<24)) {
			return strconv.AppendInt(buf, int64(f), 10)
		}
	}
	// Match encoding/json: 'g' style with exponent cleanup.
	abs := math.Abs(f)
	fmtByte := byte('f')
	if (bits == 64 && abs != 0 && (abs < 1e-6 || abs >= 1e21)) || (bits == 32 && abs != 0 && (float32(abs) < 1e-6 || float32(abs) >= 1e21)) {
		fmtByte = 'e'
	}
	buf = strconv.AppendFloat(buf, f, fmtByte, -1, bits)
	if fmtByte == 'e' {
		// clean e-09 -> e-9 like stdlib
		n := len(buf)
		if n >= 4 && buf[n-4] == 'e' && buf[n-3] == '-' && buf[n-2] == '0' {
			buf[n-2] = buf[n-1]
			buf = buf[:n-1]
		}
	}
	return buf
}

const hexDigits = "0123456789abcdef"

// safeASCII marks the ASCII bytes that need no escaping in a JSON string;
// htmlSafeASCII additionally excludes <, > and &.
var safeASCII, htmlSafeASCII = func() (a, h [utf8.RuneSelf]bool) {
	for c := byte(0x20); c < utf8.RuneSelf; c++ {
		a[c] = c != '"' && c != '\\'
		h[c] = a[c] && c != '<' && c != '>' && c != '&'
	}
	return
}()

const (
	swarOnes = 0x0101010101010101
	swarHigh = 0x8080808080808080
)

func swarHasZero(v uint64) uint64 { return (v - swarOnes) & ^v & swarHigh }

// skipSafe returns the index of the first byte of s at or after i that may
// need escaping (control, quote, backslash, non-ASCII, and optionally <>&),
// checking eight bytes at a time.
func skipSafe(s string, i int, html bool) int {
	for i+8 <= len(s) {
		w := binary.LittleEndian.Uint64(unsafe.Slice(unsafe.StringData(s), len(s))[i:])
		bad := (w - swarOnes*0x20) & ^w & swarHigh // byte < 0x20
		bad |= w & swarHigh                        // non-ASCII
		bad |= swarHasZero(w ^ (swarOnes * '"'))
		bad |= swarHasZero(w ^ (swarOnes * '\\'))
		if html {
			bad |= swarHasZero(w ^ (swarOnes * '<'))
			bad |= swarHasZero(w ^ (swarOnes * '>'))
			bad |= swarHasZero(w ^ (swarOnes * '&'))
		}
		if bad != 0 {
			return i
		}
		i += 8
	}
	return i
}

func appendString(buf []byte, s string, escapeHTML encFlags) []byte {
	html := escapeHTML.html()
	safe := &safeASCII
	if html {
		safe = &htmlSafeASCII
	}
	if cap(buf)-len(buf) < len(s)+2 {
		buf = slices.Grow(buf, len(s)+2)
	}
	buf = append(buf, '"')
	start := 0
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			if safe[c] {
				i++
				if i+8 <= len(s) {
					i = skipSafe(s, i, html)
				}
				continue
			}
			buf = append(buf, s[start:i]...)
			switch c {
			case '"', '\\':
				buf = append(buf, '\\', c)
			case '\n':
				buf = append(buf, '\\', 'n')
			case '\r':
				buf = append(buf, '\\', 'r')
			case '\t':
				buf = append(buf, '\\', 't')
			case '\b':
				buf = append(buf, '\\', 'b')
			case '\f':
				buf = append(buf, '\\', 'f')
			default:
				buf = append(buf, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			buf = append(buf, s[start:i]...)
			buf = append(buf, '\\', 'u', 'f', 'f', 'f', 'd')
			i++
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			buf = append(buf, s[start:i]...)
			buf = append(buf, '\\', 'u', '2', '0', '2', hexDigits[r&0xf])
			i += size
			start = i
			continue
		}
		i += size
		if i+8 <= len(s) {
			i = skipSafe(s, i, html)
		}
	}
	buf = append(buf, s[start:]...)
	return append(buf, '"')
}

func appendStringBytes(buf []byte, b []byte, escapeHTML encFlags) []byte {
	return appendString(buf, unsafe.String(unsafe.SliceData(b), len(b)), escapeHTML)
}

func isNilInterface(v any) bool {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

const b64chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

func appendBase64(buf []byte, src []byte) []byte {
	buf = append(buf, '"')
	for i := 0; i < len(src); i += 3 {
		var v uint32
		n := 0
		for j := 0; j < 3 && i+j < len(src); j++ {
			v = v<<8 | uint32(src[i+j])
			n++
		}
		v <<= uint(8 * (3 - n))
		buf = append(buf, b64chars[v>>18&63], b64chars[v>>12&63])
		if n > 1 {
			buf = append(buf, b64chars[v>>6&63])
		} else {
			buf = append(buf, '=')
		}
		if n > 2 {
			buf = append(buf, b64chars[v&63])
		} else {
			buf = append(buf, '=')
		}
	}
	return append(buf, '"')
}

func base64Decode(s string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(s)
}

// ---- Encoder / Decoder ----

// Encoder writes JSON values to a stream.
type Encoder struct {
	w          io.Writer
	escapeHTML bool
	indentPfx  string
	indent     string
	escapeSet  bool
}

func NewEncoder(w io.Writer) *Encoder { return &Encoder{w: w, escapeHTML: true} }

func (e *Encoder) SetEscapeHTML(on bool) { e.escapeHTML = on; e.escapeSet = true }
func (e *Encoder) SetIndent(prefix, indent string) {
	e.indentPfx, e.indent = prefix, indent
}

func (e *Encoder) Encode(v any) error {
	bp := bufPool.Get().(*[]byte)
	b := (*bp)[:0]
	var err error
	b, err = appendAny(b, v, htmlFlags(e.escapeHTML))
	if err != nil {
		if cap(b) <= maxPooledBufferSize {
			*bp = b
			bufPool.Put(bp)
		}
		return err
	}
	if e.indent != "" || e.indentPfx != "" {
		var out bytes.Buffer
		if err := Indent(&out, b, e.indentPfx, e.indent); err != nil {
			if cap(b) <= maxPooledBufferSize {
				*bp = b
				bufPool.Put(bp)
			}
			return err
		}
		out.WriteByte('\n')
		_, err = e.w.Write(out.Bytes())
		if cap(b) <= maxPooledBufferSize {
			*bp = b
			bufPool.Put(bp)
		}
		return err
	}
	b = append(b, '\n')
	_, err = e.w.Write(b)
	if cap(b) <= maxPooledBufferSize {
		*bp = b
		bufPool.Put(bp)
	}
	return err
}
