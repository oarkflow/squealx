package json

import (
	"bytes"
	"encoding"
	"encoding/binary"
	"reflect"
	"strconv"
	"sync"
	"unicode/utf8"
	"unsafe"
)

// Unmarshal parses JSON into v (pointer).
func Unmarshal(data []byte, v any) error {
	return unmarshal(data, v, false)
}

func unmarshal(data []byte, v any, useNumber bool) error {
	return unmarshalOptions(data, v, useNumber, false)
}

// unmarshalOptions validates data first, as encoding/json does: a syntax error
// is reported (with the exact message and offset) before anything is decoded,
// and the destination is left untouched.
func unmarshalOptions(data []byte, v any, useNumber, disallowUnknown bool) error {
	if !Valid(data) {
		if err := checkValid(data); err != nil {
			return err
		}
		return &SyntaxError{msg: "invalid JSON", Offset: 0}
	}
	return unmarshalValid(data, v, useNumber, disallowUnknown)
}

// unmarshalValid decodes data, which the caller has already validated.
func unmarshalValid(data []byte, v any, useNumber, disallowUnknown bool) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return &InvalidUnmarshalError{Type: reflect.TypeOf(v)}
	}
	d := decoder{data: data, useNumber: useNumber, disallowUnknown: disallowUnknown}
	d.skipWS()
	if p, ok := v.(*any); ok && *p == nil {
		val, err := d.parseAny()
		if err != nil {
			return err
		}
		*p = val
		return d.saved
	}
	if p, ok := v.(*map[string]any); ok {
		if err := d.decodeMapStringAny(p, mapStringAnyType); err != nil {
			return err
		}
		return d.saved
	}
	elem := rv.Elem()
	if elem.Kind() == reflect.Struct && !typeImplementsUnmarshaler(rv.Type()) && !typeImplementsUnmarshaler(elem.Type()) && !typeImplementsTextUnmarshaler(rv.Type()) {
		switch d.data[d.pos] {
		case 'n':
			d.pos += 4
		case '{':
			if err := d.decodeCompiledStruct(getCompiledDecStruct(elem.Type()), rv.UnsafePointer()); err != nil {
				return err
			}
		default:
			kind := valueKindName(d.data[d.pos])
			end, _ := scanValue(d.data, d.pos)
			d.pos = end
			d.typeError(kind, elem.Type())
		}
	} else if err := d.value(rv); err != nil {
		return err
	}
	return d.saved
}

type decoder struct {
	data            []byte
	pos             int
	useNumber       bool
	disallowUnknown bool
	depth           int

	saved      error      // first non-fatal error (type mismatch); decoding continued
	fieldStack []fieldCtx // struct fields being decoded, for error context

	// Scratch stacks used while building interface{} trees, so that each
	// array and map is allocated once at its final size.
	anyScratch []any
	kvScratch  []kvPair
}

type kvPair struct {
	k string
	v any
}

// fieldCtx identifies a struct field being decoded. Names are only resolved
// if an error has to be reported.
type fieldCtx struct {
	cs *compiledDecStruct
	f  *decField
}

// maxNestingDepth matches encoding/json: deeper input is rejected so hostile
// documents cannot exhaust the goroutine stack.
const maxNestingDepth = 10000

func (d *decoder) enter() error {
	d.depth++
	if d.depth > maxNestingDepth {
		return d.err("exceeded max depth")
	}
	return nil
}

var textUnmarshalerType = reflect.TypeOf((*encoding.TextUnmarshaler)(nil)).Elem()
var textUnmarshalerCache sync.Map // reflect.Type -> bool

func typeImplementsTextUnmarshaler(t reflect.Type) bool {
	if cached, ok := textUnmarshalerCache.Load(t); ok {
		return cached.(bool)
	}
	implements := t.Implements(textUnmarshalerType)
	actual, _ := textUnmarshalerCache.LoadOrStore(t, implements)
	return actual.(bool)
}

var unmarshalerType = reflect.TypeOf((*Unmarshaler)(nil)).Elem()
var unmarshalerCache sync.Map // reflect.Type -> bool

func typeImplementsUnmarshaler(t reflect.Type) bool {
	if cached, ok := unmarshalerCache.Load(t); ok {
		return cached.(bool)
	}
	implements := t.Implements(unmarshalerType)
	actual, _ := unmarshalerCache.LoadOrStore(t, implements)
	return actual.(bool)
}

func (d *decoder) err(msg string) error {
	return &SyntaxError{msg: msg, Offset: int64(d.pos)}
}

func (d *decoder) skipWS() {
	for d.pos < len(d.data) {
		switch d.data[d.pos] {
		case ' ', '\t', '\n', '\r':
			d.pos++
		default:
			return
		}
	}
}

func (d *decoder) literal(lit string) error {
	if d.pos+len(lit) > len(d.data) || string(d.data[d.pos:d.pos+len(lit)]) != lit {
		return d.err("invalid character in literal")
	}
	d.pos += len(lit)
	return nil
}

// string parses a JSON string starting at the opening quote.
func (d *decoder) string() (string, error) {
	// d.data[d.pos] == '"'
	d.pos++
	start := d.pos
	d.pos = skipPlain(d.data, d.pos)
	if d.pos >= len(d.data) {
		return "", d.err("unexpected end of JSON input")
	}
	switch c := d.data[d.pos]; {
	case c == '"':
		s := coerceUTF8(string(d.data[start:d.pos]))
		d.pos++
		return s, nil
	case c == '\\':
		return d.stringEscaped(start)
	}
	return "", d.err("invalid character in string literal")
}

func (d *decoder) stringEscaped(start int) (string, error) {
	s, pos, err := decodeEscapedString(d.data, start, d.pos)
	d.pos = pos
	if err != nil {
		return s, err
	}
	return coerceUTF8(s), nil
}

// coerceUTF8 replaces each invalid UTF-8 byte with U+FFFD, as encoding/json
// does when decoding strings. Valid input is returned without allocating.
func coerceUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	b := make([]byte, 0, len(s)+8)
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			b = utf8.AppendRune(b, utf8.RuneError)
		} else {
			b = append(b, s[i:i+size]...)
		}
		i += size
	}
	return string(b)
}

const unicodeReplacement = '\uFFFD'

// scanJSONNumberString returns the end of a syntactically valid JSON number, or -1.
func scanJSONNumberString(data string, start int) int {
	i := start
	if i < len(data) && data[i] == '-' {
		i++
	}
	if i >= len(data) {
		return -1
	}
	if data[i] == '0' {
		i++
		if i < len(data) && data[i] >= '0' && data[i] <= '9' {
			return -1
		}
	} else if data[i] >= '1' && data[i] <= '9' {
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	} else {
		return -1
	}
	if i < len(data) && data[i] == '.' {
		i++
		fraction := i
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
		if i == fraction {
			return -1
		}
	}
	if i < len(data) && (data[i] == 'e' || data[i] == 'E') {
		i++
		if i < len(data) && (data[i] == '+' || data[i] == '-') {
			i++
		}
		exponent := i
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
		if i == exponent {
			return -1
		}
	}
	return i
}

// scanJSONNumber returns the end of a syntactically valid JSON number, or -1.
func scanJSONNumber(data []byte, start int) int {
	i := start
	if i < len(data) && data[i] == '-' {
		i++
	}
	if i >= len(data) {
		return -1
	}
	if data[i] == '0' {
		i++
		if i < len(data) && data[i] >= '0' && data[i] <= '9' {
			return -1
		}
	} else if data[i] >= '1' && data[i] <= '9' {
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	} else {
		return -1
	}
	if i < len(data) && data[i] == '.' {
		i++
		fraction := i
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
		if i == fraction {
			return -1
		}
	}
	if i < len(data) && (data[i] == 'e' || data[i] == 'E') {
		i++
		if i < len(data) && (data[i] == '+' || data[i] == '-') {
			i++
		}
		exponent := i
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
		if i == exponent {
			return -1
		}
	}
	return i
}

// keyView returns an unsafe view of an unescaped key (no copy).
// Only for transient matching (struct fields), never retained.
func (d *decoder) keyView() (string, error) {
	d.pos++ // opening quote
	start := d.pos
	d.pos = skipPlain(d.data, d.pos)
	if d.pos >= len(d.data) {
		return "", d.err("unexpected end of JSON input")
	}
	switch c := d.data[d.pos]; {
	case c == '"':
		s := unsafe.String(unsafe.SliceData(d.data[start:]), d.pos-start)
		d.pos++
		return s, nil
	case c == '\\':
		d.pos = start - 1
		return d.string()
	}
	return "", d.err("invalid character in string literal")
}

func (d *decoder) skipValue() error {
	end, ok := validateValue(d.data, d.pos)
	if !ok {
		return d.err("invalid JSON value")
	}
	d.pos = end
	return nil
}

// scanValue returns the end offset of the JSON value at pos.
func scanValue(data []byte, pos int) (int, error) {
	for pos < len(data) && isWS(data[pos]) {
		pos++
	}
	if pos >= len(data) {
		return pos, &SyntaxError{msg: "unexpected end of JSON input", Offset: int64(pos)}
	}
	switch data[pos] {
	case '"':
		pos++
		for pos < len(data) {
			switch data[pos] {
			case '\\':
				pos += 2
			case '"':
				return pos + 1, nil
			default:
				pos++
			}
		}
	case '{', '[':
		depth := 0
		for pos < len(data) {
			switch data[pos] {
			case '"':
				end, err := scanValue(data, pos)
				if err != nil {
					return end, err
				}
				pos = end
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return pos + 1, nil
				}
			}
			pos++
		}
	default:
		for pos < len(data) && !isWS(data[pos]) && data[pos] != ',' && data[pos] != '}' && data[pos] != ']' {
			pos++
		}
		if pos > 0 {
			return pos, nil
		}
	}
	return pos, &SyntaxError{msg: "unexpected end of JSON input", Offset: int64(pos)}
}

func isWS(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

// Valid reports whether data is valid JSON without allocating.
func Valid(data []byte) bool {
	pos, ok := validateValue(data, 0)
	if !ok {
		return false
	}
	for pos < len(data) && isWS(data[pos]) {
		pos++
	}
	return pos == len(data)
}

func validateValue(data []byte, pos int) (int, bool) {
	return validateValueDepth(data, pos, 0)
}

func validateValueDepth(data []byte, pos, depth int) (int, bool) {
	for pos < len(data) && isWS(data[pos]) {
		pos++
	}
	if pos >= len(data) {
		return pos, false
	}
	switch data[pos] {
	case 'n':
		if pos+4 <= len(data) && string(data[pos:pos+4]) == "null" {
			return pos + 4, true
		}
		return pos, false
	case 't':
		if pos+4 <= len(data) && string(data[pos:pos+4]) == "true" {
			return pos + 4, true
		}
		return pos, false
	case 'f':
		if pos+5 <= len(data) && string(data[pos:pos+5]) == "false" {
			return pos + 5, true
		}
		return pos, false
	case '"':
		return validateString(data, pos)
	case '{':
		if depth >= maxNestingDepth {
			return pos, false
		}
		pos++
		for pos < len(data) && isWS(data[pos]) {
			pos++
		}
		if pos < len(data) && data[pos] == '}' {
			return pos + 1, true
		}
		for {
			for pos < len(data) && isWS(data[pos]) {
				pos++
			}
			if pos >= len(data) || data[pos] != '"' {
				return pos, false
			}
			var ok bool
			pos, ok = validateString(data, pos)
			if !ok {
				return pos, false
			}
			for pos < len(data) && isWS(data[pos]) {
				pos++
			}
			if pos >= len(data) || data[pos] != ':' {
				return pos, false
			}
			pos++
			pos, ok = validateValueDepth(data, pos, depth+1)
			if !ok {
				return pos, false
			}
			for pos < len(data) && isWS(data[pos]) {
				pos++
			}
			if pos >= len(data) {
				return pos, false
			}
			if data[pos] == ',' {
				pos++
				continue
			}
			if data[pos] == '}' {
				return pos + 1, true
			}
			return pos, false
		}
	case '[':
		if depth >= maxNestingDepth {
			return pos, false
		}
		pos++
		for pos < len(data) && isWS(data[pos]) {
			pos++
		}
		if pos < len(data) && data[pos] == ']' {
			return pos + 1, true
		}
		for {
			var ok bool
			pos, ok = validateValueDepth(data, pos, depth+1)
			if !ok {
				return pos, false
			}
			for pos < len(data) && isWS(data[pos]) {
				pos++
			}
			if pos >= len(data) {
				return pos, false
			}
			if data[pos] == ',' {
				pos++
				continue
			}
			if data[pos] == ']' {
				return pos + 1, true
			}
			return pos, false
		}
	default:
		end := scanJSONNumber(data, pos)
		if end < 0 {
			return pos, false
		}
		return end, true
	}
}

// skipPlain returns the index of the first byte at or after i that is a quote,
// a backslash or a control character (len(data) if there is none), examining
// eight bytes at a time. Bytes >= 0x80 are plain.
func skipPlain(data []byte, i int) int {
	for i+8 <= len(data) {
		w := binary.LittleEndian.Uint64(data[i:])
		if (w-swarOnes*0x20)&^w&swarHigh|swarHasZero(w^(swarOnes*'"'))|swarHasZero(w^(swarOnes*'\\')) != 0 {
			break
		}
		i += 8
	}
	for i < len(data) {
		if c := data[i]; c == '"' || c == '\\' || c < 0x20 {
			return i
		}
		i++
	}
	return i
}

func validateString(data []byte, pos int) (int, bool) {
	pos++ // opening quote
	for {
		pos = skipPlain(data, pos)
		if pos >= len(data) {
			return pos, false
		}
		c := data[pos]
		if c == '"' {
			return pos + 1, true
		}
		if c == '\\' {
			pos++
			if pos >= len(data) {
				return pos, false
			}
			switch data[pos] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				pos++
			case 'u':
				if pos+4 >= len(data) {
					return pos, false
				}
				if _, ok := parseHex4(data[pos+1 : pos+5]); !ok {
					return pos, false
				}
				pos += 5
			default:
				return pos, false
			}
			continue
		}
		return pos, false // control character
	}
}

// Compact appends the compacted form of src to dst.
func Compact(dst *bytes.Buffer, src []byte) error {
	if !Valid(src) {
		if err := checkValid(src); err != nil {
			return err
		}
		return &SyntaxError{msg: "invalid JSON", Offset: 0}
	}
	dst.Grow(len(src))
	start := 0
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch c {
		case ' ', '\t', '\n', '\r':
			dst.Write(src[start:i])
			start = i + 1
		case '"':
			// Skip the string body in one step.
			i++
			for i < len(src) && src[i] != '"' {
				if src[i] == '\\' {
					i++
				}
				i++
			}
		}
	}
	dst.Write(src[start:])
	return nil
}

// Indent appends to dst an indented form of the JSON-encoded src. Leading
// whitespace in src is dropped and trailing whitespace is preserved.
func Indent(dst *bytes.Buffer, src []byte, prefix, indent string) error {
	if !Valid(src) {
		if err := checkValid(src); err != nil {
			return err
		}
		return &SyntaxError{msg: "invalid JSON", Offset: 0}
	}
	end := len(src)
	for end > 0 && isSpace(src[end-1]) {
		end--
	}
	dst.Grow(len(src) + len(src)/2)
	depth := 0
	needIndent := false
	newline := func() {
		dst.WriteByte('\n')
		dst.WriteString(prefix)
		for i := 0; i < depth; i++ {
			dst.WriteString(indent)
		}
	}
	for i := 0; i < end; i++ {
		c := src[i]
		if isSpace(c) {
			continue
		}
		if needIndent && c != '}' && c != ']' {
			needIndent = false
			depth++
			newline()
		}
		switch c {
		case '"':
			j := i + 1
			for j < end && src[j] != '"' {
				if src[j] == '\\' {
					j++
				}
				j++
			}
			dst.Write(src[i : j+1])
			i = j
		case '{', '[':
			needIndent = true
			dst.WriteByte(c)
		case ',':
			dst.WriteByte(c)
			newline()
		case ':':
			dst.WriteByte(c)
			dst.WriteByte(' ')
		case '}', ']':
			if needIndent {
				needIndent = false
			} else {
				depth--
				newline()
			}
			dst.WriteByte(c)
		default:
			dst.WriteByte(c)
		}
	}
	dst.Write(src[end:])
	return nil
}

// HTMLEscape appends the HTML-escaped form of src to dst.
func HTMLEscape(dst *bytes.Buffer, src []byte) {
	start := 0
	for i := 0; i < len(src); {
		switch src[i] {
		case '<':
			dst.Write(src[start:i])
			dst.WriteString("\\u003c")
			i++
			start = i
			continue
		case '>':
			dst.Write(src[start:i])
			dst.WriteString("\\u003e")
			i++
			start = i
			continue
		case '&':
			dst.Write(src[start:i])
			dst.WriteString("\\u0026")
			i++
			start = i
			continue
		}
		// utf8 sequences for 2028/2029
		if i+2 < len(src) && src[i] == 0xe2 && src[i+1] == 0x80 && (src[i+2] == 0xa8 || src[i+2] == 0xa9) {
			dst.Write(src[start:i])
			if src[i+2] == 0xa8 {
				dst.WriteString("\\u2028")
			} else {
				dst.WriteString("\\u2029")
			}
			i += 3
			start = i
			continue
		}
		if src[i] < utf8.RuneSelf {
			i++
			continue
		}
		_, size := utf8.DecodeRune(src[i:])
		i += size
	}
	dst.Write(src[start:])
}

// parseAny decodes into plain Go values without reflection.
func (d *decoder) parseAny() (any, error) {
	if err := d.enter(); err != nil {
		return nil, err
	}
	v, err := d.parseAnyInner()
	d.depth--
	return v, err
}

func (d *decoder) parseAnyInner() (any, error) {
	d.skipWS()
	if d.pos >= len(d.data) {
		return nil, d.err("unexpected end of JSON input")
	}
	switch c := d.data[d.pos]; {
	case c == 'n':
		return nil, d.literal("null")
	case c == 't':
		return true, d.literal("true")
	case c == 'f':
		return false, d.literal("false")
	case c == '"':
		return d.string()
	case c == '{':
		d.pos++
		d.skipWS()
		if d.pos < len(d.data) && d.data[d.pos] == '}' {
			d.pos++
			return map[string]any{}, nil
		}
		// Collect entries on a scratch stack, then build a map of exactly the
		// right size.
		base := len(d.kvScratch)
		for {
			d.skipWS()
			if d.pos >= len(d.data) || d.data[d.pos] != '"' {
				return nil, d.err("invalid character looking for beginning of object key string")
			}
			key, err := d.string()
			if err != nil {
				return nil, err
			}
			d.skipWS()
			if d.pos >= len(d.data) || d.data[d.pos] != ':' {
				return nil, d.err("invalid character after object key")
			}
			d.pos++
			val, err := d.parseAny()
			if err != nil {
				d.kvScratch = d.kvScratch[:base]
				return nil, err
			}
			d.kvScratch = append(d.kvScratch, kvPair{key, val})
			d.skipWS()
			if d.pos >= len(d.data) {
				d.kvScratch = d.kvScratch[:base]
				return nil, d.err("unexpected end of JSON input")
			}
			if d.data[d.pos] == ',' {
				d.pos++
				continue
			}
			if d.data[d.pos] == '}' {
				d.pos++
				entries := d.kvScratch[base:]
				m := make(map[string]any, len(entries))
				for i := range entries {
					m[entries[i].k] = entries[i].v
					entries[i] = kvPair{} // do not retain
				}
				d.kvScratch = d.kvScratch[:base]
				return m, nil
			}
			d.kvScratch = d.kvScratch[:base]
			return nil, d.err("invalid character after object key:value pair")
		}
	case c == '[':
		d.pos++
		d.skipWS()
		if d.pos < len(d.data) && d.data[d.pos] == ']' {
			d.pos++
			return []any{}, nil
		}
		base := len(d.anyScratch)
		for {
			val, err := d.parseAny()
			if err != nil {
				d.anyScratch = d.anyScratch[:base]
				return nil, err
			}
			d.anyScratch = append(d.anyScratch, val)
			d.skipWS()
			if d.pos >= len(d.data) {
				d.anyScratch = d.anyScratch[:base]
				return nil, d.err("unexpected end of JSON input")
			}
			if d.data[d.pos] == ',' {
				d.pos++
				continue
			}
			if d.data[d.pos] == ']' {
				d.pos++
				items := d.anyScratch[base:]
				out := make([]any, len(items))
				copy(out, items)
				clear(items)
				d.anyScratch = d.anyScratch[:base]
				return out, nil
			}
			d.anyScratch = d.anyScratch[:base]
			return nil, d.err("invalid character after array element")
		}
	default:
		start := d.pos
		end := scanJSONNumber(d.data, start)
		if end < 0 {
			return nil, d.err("invalid character looking for beginning of value")
		}
		d.pos = end
		litBytes := d.data[start:end]
		if d.useNumber {
			return Number(litBytes), nil
		}
		if n, ok := parseIntFast(litBytes); ok {
			return float64(n), nil
		}
		lit := unsafe.String(&litBytes[0], len(litBytes))
		f, err := strconv.ParseFloat(lit, 64)
		if err != nil {
			// encoding/json records the error and yields nil for this value.
			d.saveError(&UnmarshalTypeError{Value: "number " + lit, Type: reflect.TypeFor[float64](), Offset: int64(d.pos)})
			return nil, nil
		}
		return f, nil
	}
}
