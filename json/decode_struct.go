package json

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"
)

type decFunc func(d *decoder, p unsafe.Pointer) error

type decField struct {
	name     string
	offset   uintptr
	steps    []ptrStep
	hasPtr   bool
	asString bool
	typ      reflect.Type
	dec      decFunc
}

type compiledDecStruct struct {
	typ    reflect.Type
	fields []decField
	byName map[string]int
	byFold map[string]int
}

var structDecCache sync.Map // reflect.Type -> *compiledDecStruct

func getCompiledDecStruct(t reflect.Type) *compiledDecStruct {
	if v, ok := structDecCache.Load(t); ok {
		return v.(*compiledDecStruct)
	}
	cs := compileDecStruct(t)
	actual, _ := structDecCache.LoadOrStore(t, cs)
	return actual.(*compiledDecStruct)
}

func compileDecStruct(t reflect.Type) *compiledDecStruct {
	cs := &compiledDecStruct{typ: t}
	for _, f := range cachedStructFields(t) {
		off, steps, hasPtr := fieldAccess(t, f.index)
		cs.fields = append(cs.fields, decField{
			name:     f.name,
			offset:   off,
			steps:    steps,
			hasPtr:   hasPtr,
			asString: f.quoted,
			typ:      f.typ,
			dec:      compileDecoder(f.typ),
		})
	}
	if len(cs.fields) > 8 {
		cs.byName = make(map[string]int, len(cs.fields))
		cs.byFold = make(map[string]int, len(cs.fields))
		for i := range cs.fields {
			cs.byName[cs.fields[i].name] = i
			k := foldKey(cs.fields[i].name)
			if _, dup := cs.byFold[k]; !dup {
				cs.byFold[k] = i
			}
		}
	}
	return cs
}

// findHint is find with a guess: JSON objects usually list their keys in
// struct order, so the field after the previous match is tried first.
func (cs *compiledDecStruct) findHint(key string, hint int) (*decField, int) {
	if hint < len(cs.fields) && cs.fields[hint].name == key {
		return &cs.fields[hint], hint + 1
	}
	f := cs.find(key)
	if f == nil {
		return nil, hint
	}
	return f, int(uintptr(unsafe.Pointer(f))-uintptr(unsafe.Pointer(&cs.fields[0])))/int(unsafe.Sizeof(cs.fields[0])) + 1
}

func (cs *compiledDecStruct) find(key string) *decField {
	if len(cs.fields) <= 8 {
		for i := range cs.fields {
			if cs.fields[i].name == key {
				return &cs.fields[i]
			}
		}
		for i := range cs.fields {
			if strings.EqualFold(cs.fields[i].name, key) {
				return &cs.fields[i]
			}
		}
		return nil
	}
	if i, ok := cs.byName[key]; ok {
		return &cs.fields[i]
	}
	if i, ok := cs.byFold[foldKey(key)]; ok {
		return &cs.fields[i]
	}
	return nil
}

func compileDecoder(t reflect.Type) decFunc {
	if typeImplementsUnmarshaler(reflect.PointerTo(t)) || typeImplementsUnmarshaler(t) || typeImplementsTextUnmarshaler(reflect.PointerTo(t)) {
		return func(d *decoder, p unsafe.Pointer) error {
			rv := reflect.NewAt(t, p).Elem()
			return d.value(rv)
		}
	}
	switch t.Kind() {
	case reflect.String:
		if isNumberType(t) {
			return func(d *decoder, p unsafe.Pointer) error {
				rv := reflect.NewAt(t, p).Elem()
				return d.value(rv)
			}
		}
		return func(d *decoder, p unsafe.Pointer) error {
			d.skipWS()
			if d.pos >= len(d.data) {
				return d.err("unexpected end of JSON input")
			}
			switch d.data[d.pos] {
			case 'n':
				return d.literal("null")
			case '"':
				s, err := d.string()
				if err != nil {
					return err
				}
				*(*string)(p) = s
				return nil
			default:
				return &UnmarshalTypeError{Value: valueKindName(d.data[d.pos]), Type: t, Offset: int64(d.pos)}
			}
		}
	case reflect.Bool:
		return func(d *decoder, p unsafe.Pointer) error {
			d.skipWS()
			if d.pos >= len(d.data) {
				return d.err("unexpected end of JSON input")
			}
			switch d.data[d.pos] {
			case 'n':
				return d.literal("null")
			case 't':
				if err := d.literal("true"); err != nil {
					return err
				}
				*(*bool)(p) = true
				return nil
			case 'f':
				if err := d.literal("false"); err != nil {
					return err
				}
				*(*bool)(p) = false
				return nil
			default:
				return &UnmarshalTypeError{Value: valueKindName(d.data[d.pos]), Type: t, Offset: int64(d.pos)}
			}
		}
	case reflect.Int:
		return func(d *decoder, p unsafe.Pointer) error {
			n, isNull, err := d.parseSignedInt(t, 64)
			if err != nil || isNull {
				return err
			}
			*(*int)(p) = int(n)
			return nil
		}
	case reflect.Int64:
		return func(d *decoder, p unsafe.Pointer) error {
			n, isNull, err := d.parseSignedInt(t, 64)
			if err != nil || isNull {
				return err
			}
			*(*int64)(p) = n
			return nil
		}
	case reflect.Int32:
		return func(d *decoder, p unsafe.Pointer) error {
			n, isNull, err := d.parseSignedInt(t, 32)
			if err != nil || isNull {
				return err
			}
			*(*int32)(p) = int32(n)
			return nil
		}
	case reflect.Int16:
		return func(d *decoder, p unsafe.Pointer) error {
			n, isNull, err := d.parseSignedInt(t, 16)
			if err != nil || isNull {
				return err
			}
			*(*int16)(p) = int16(n)
			return nil
		}
	case reflect.Int8:
		return func(d *decoder, p unsafe.Pointer) error {
			n, isNull, err := d.parseSignedInt(t, 8)
			if err != nil || isNull {
				return err
			}
			*(*int8)(p) = int8(n)
			return nil
		}
	case reflect.Uint:
		return func(d *decoder, p unsafe.Pointer) error {
			n, isNull, err := d.parseUnsignedInt(t, 64)
			if err != nil || isNull {
				return err
			}
			*(*uint)(p) = uint(n)
			return nil
		}
	case reflect.Uint64:
		return func(d *decoder, p unsafe.Pointer) error {
			n, isNull, err := d.parseUnsignedInt(t, 64)
			if err != nil || isNull {
				return err
			}
			*(*uint64)(p) = n
			return nil
		}
	case reflect.Float64:
		return func(d *decoder, p unsafe.Pointer) error {
			f, isNull, err := d.parseFloatVal(t, 64)
			if err != nil || isNull {
				return err
			}
			*(*float64)(p) = f
			return nil
		}
	case reflect.Float32:
		return func(d *decoder, p unsafe.Pointer) error {
			f, isNull, err := d.parseFloatVal(t, 32)
			if err != nil || isNull {
				return err
			}
			*(*float32)(p) = float32(f)
			return nil
		}
	case reflect.Slice:
		if t == sliceStringType {
			return func(d *decoder, p unsafe.Pointer) error {
				return d.decodeStringSlice((*[]string)(p), t)
			}
		}
		if t == sliceByteType {
			return func(d *decoder, p unsafe.Pointer) error {
				rv := reflect.NewAt(t, p).Elem()
				return d.value(rv)
			}
		}
		return func(d *decoder, p unsafe.Pointer) error {
			rv := reflect.NewAt(t, p).Elem()
			return d.value(rv)
		}
	case reflect.Map:
		if t == mapStringAnyType {
			return func(d *decoder, p unsafe.Pointer) error {
				return d.decodeMapStringAny((*map[string]any)(p), t)
			}
		}
		if t == mapStringStringType {
			return func(d *decoder, p unsafe.Pointer) error {
				return d.decodeMapStringString((*map[string]string)(p), t)
			}
		}
		return func(d *decoder, p unsafe.Pointer) error {
			rv := reflect.NewAt(t, p).Elem()
			return d.value(rv)
		}
	case reflect.Struct:
		return func(d *decoder, p unsafe.Pointer) error {
			d.skipWS()
			if d.pos >= len(d.data) {
				return d.err("unexpected end of JSON input")
			}
			if d.data[d.pos] == 'n' {
				return d.literal("null")
			}
			if d.data[d.pos] != '{' {
				return &UnmarshalTypeError{Value: valueKindName(d.data[d.pos]), Type: t, Offset: int64(d.pos)}
			}
			return d.decodeCompiledStruct(getCompiledDecStruct(t), p)
		}
	case reflect.Interface:
		if t.NumMethod() == 0 {
			return func(d *decoder, p unsafe.Pointer) error {
				val, err := d.parseAny()
				if err != nil {
					return err
				}
				*(*any)(p) = val
				return nil
			}
		}
		return func(d *decoder, p unsafe.Pointer) error {
			rv := reflect.NewAt(t, p).Elem()
			return d.value(rv)
		}
	default:
		return func(d *decoder, p unsafe.Pointer) error {
			rv := reflect.NewAt(t, p).Elem()
			return d.value(rv)
		}
	}
}

func valueKindName(c byte) string {
	switch c {
	case '"':
		return "string"
	case '{':
		return "object"
	case '[':
		return "array"
	case 't', 'f':
		return "bool"
	case 'n':
		return "null"
	default:
		return "number"
	}
}

func (d *decoder) decodeCompiledStruct(cs *compiledDecStruct, base unsafe.Pointer) error {
	if err := d.enter(); err != nil {
		return err
	}
	err := d.decodeCompiledStructInner(cs, base)
	d.depth--
	return err
}

func (d *decoder) decodeCompiledStructInner(cs *compiledDecStruct, base unsafe.Pointer) error {
	hint := 0
	d.pos++ // '{'
	d.skipWS()
	if d.pos < len(d.data) && d.data[d.pos] == '}' {
		d.pos++
		return nil
	}
	for {
		d.skipWS()
		if d.pos >= len(d.data) || d.data[d.pos] != '"' {
			return d.err("invalid character looking for beginning of object key string")
		}
		key, err := d.keyView()
		if err != nil {
			return err
		}
		d.skipWS()
		if d.pos >= len(d.data) || d.data[d.pos] != ':' {
			return d.err("invalid character after object key")
		}
		d.pos++
		var f *decField
		f, hint = cs.findHint(key, hint)
		if f == nil {
			if d.disallowUnknown {
				d.saveError(fmt.Errorf("json: unknown field %q", key))
			}
			if err := d.skipValue(); err != nil {
				return err
			}
		} else {
			var fp unsafe.Pointer
			if !f.hasPtr {
				fp = unsafe.Add(base, f.offset)
			} else {
				fp = d.resolveStepsAlloc(base, f)
			}
			d.skipWS()
			start := d.pos
			d.fieldStack = append(d.fieldStack, fieldCtx{cs, f})
			err := d.decodeField(f, fp)
			if err != nil {
				err = d.childErr(start, err)
			}
			d.fieldStack = d.fieldStack[:len(d.fieldStack)-1]
			if err != nil {
				return err
			}
		}
		d.skipWS()
		if d.pos >= len(d.data) {
			return d.err("unexpected end of JSON input")
		}
		if d.data[d.pos] == ',' {
			d.pos++
			continue
		}
		if d.data[d.pos] == '}' {
			d.pos++
			return nil
		}
		return d.err("invalid character after object key:value pair")
	}
}

func (d *decoder) resolveStepsAlloc(base unsafe.Pointer, f *decField) unsafe.Pointer {
	fp := base
	for _, st := range f.steps {
		fp = unsafe.Add(fp, st.offset)
		if st.deref {
			ptr := *(*unsafe.Pointer)(fp)
			if ptr == nil {
				ptr = reflect.New(st.elemType).UnsafePointer()
				*(*unsafe.Pointer)(fp) = ptr
			}
			fp = ptr
		}
	}
	return fp
}

func (d *decoder) parseSignedInt(t reflect.Type, bitSize int) (int64, bool, error) {
	d.skipWS()
	if d.pos >= len(d.data) {
		return 0, false, d.err("unexpected end of JSON input")
	}
	if d.data[d.pos] == 'n' {
		return 0, true, d.literal("null")
	}
	c := d.data[d.pos]
	if c != '-' && (c < '0' || c > '9') {
		return 0, false, &UnmarshalTypeError{Value: valueKindName(c), Type: t, Offset: int64(d.pos)}
	}
	start := d.pos
	end := scanJSONNumber(d.data, start)
	if end < 0 {
		return 0, false, d.err("invalid character looking for beginning of value")
	}
	d.pos = end
	litBytes := d.data[start:end]
	if n, ok := parseIntFast(litBytes); ok {
		if bitSize < 64 {
			minV := -(int64(1) << (bitSize - 1))
			maxV := (int64(1) << (bitSize - 1)) - 1
			if n < minV || n > maxV {
				return 0, false, &UnmarshalTypeError{Value: "number " + string(litBytes), Type: t, Offset: int64(d.pos)}
			}
		}
		return n, false, nil
	}
	lit := unsafe.String(&litBytes[0], len(litBytes))
	if strings.ContainsAny(lit, ".eE") {
		return 0, false, &UnmarshalTypeError{Value: "number " + lit, Type: t, Offset: int64(d.pos)}
	}
	n, err := strconv.ParseInt(lit, 10, bitSize)
	if err != nil {
		return 0, false, &UnmarshalTypeError{Value: "number " + lit, Type: t, Offset: int64(d.pos)}
	}
	return n, false, nil
}

func (d *decoder) parseUnsignedInt(t reflect.Type, bitSize int) (uint64, bool, error) {
	d.skipWS()
	if d.pos >= len(d.data) {
		return 0, false, d.err("unexpected end of JSON input")
	}
	if d.data[d.pos] == 'n' {
		return 0, true, d.literal("null")
	}
	c := d.data[d.pos]
	if c < '0' || c > '9' {
		return 0, false, &UnmarshalTypeError{Value: valueKindName(c), Type: t, Offset: int64(d.pos)}
	}
	start := d.pos
	end := scanJSONNumber(d.data, start)
	if end < 0 {
		return 0, false, d.err("invalid character looking for beginning of value")
	}
	d.pos = end
	litBytes := d.data[start:end]
	lit := unsafe.String(&litBytes[0], len(litBytes))
	n, err := strconv.ParseUint(lit, 10, bitSize)
	if err != nil {
		return 0, false, &UnmarshalTypeError{Value: "number " + lit, Type: t, Offset: int64(d.pos)}
	}
	return n, false, nil
}

func (d *decoder) parseFloatVal(t reflect.Type, bitSize int) (float64, bool, error) {
	d.skipWS()
	if d.pos >= len(d.data) {
		return 0, false, d.err("unexpected end of JSON input")
	}
	if d.data[d.pos] == 'n' {
		return 0, true, d.literal("null")
	}
	c := d.data[d.pos]
	if c != '-' && (c < '0' || c > '9') {
		return 0, false, &UnmarshalTypeError{Value: valueKindName(c), Type: t, Offset: int64(d.pos)}
	}
	start := d.pos
	end := scanJSONNumber(d.data, start)
	if end < 0 {
		return 0, false, d.err("invalid character looking for beginning of value")
	}
	d.pos = end
	litBytes := d.data[start:end]
	lit := unsafe.String(&litBytes[0], len(litBytes))
	f, err := strconv.ParseFloat(lit, bitSize)
	if err != nil {
		return 0, false, &UnmarshalTypeError{Value: "number " + lit, Type: t, Offset: int64(d.pos)}
	}
	return f, false, nil
}

func parseIntFast(b []byte) (int64, bool) {
	if len(b) == 0 || len(b) > 18 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i >= len(b) {
			return 0, false
		}
	}
	var n int64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}
	if neg {
		return -n, true
	}
	return n, true
}

func (d *decoder) decodeStringSlice(sp *[]string, t reflect.Type) error {
	d.skipWS()
	if d.pos >= len(d.data) {
		return d.err("unexpected end of JSON input")
	}
	if d.data[d.pos] == 'n' {
		if err := d.literal("null"); err != nil {
			return err
		}
		*sp = nil
		return nil
	}
	if d.data[d.pos] != '[' {
		return &UnmarshalTypeError{Value: valueKindName(d.data[d.pos]), Type: t, Offset: int64(d.pos)}
	}
	d.pos++
	d.skipWS()
	s := (*sp)[:0]
	if d.pos < len(d.data) && d.data[d.pos] == ']' {
		d.pos++
		if s == nil {
			s = []string{}
		}
		*sp = s
		return nil
	}
	for {
		d.skipWS()
		if d.pos >= len(d.data) {
			return d.err("unexpected end of JSON input")
		}
		if d.data[d.pos] == 'n' {
			if err := d.literal("null"); err != nil {
				return err
			}
			s = append(s, "")
		} else if d.data[d.pos] == '"' {
			str, err := d.string()
			if err != nil {
				return err
			}
			s = append(s, str)
		} else {
			return &UnmarshalTypeError{Value: valueKindName(d.data[d.pos]), Type: t.Elem(), Offset: int64(d.pos)}
		}
		d.skipWS()
		if d.pos >= len(d.data) {
			return d.err("unexpected end of JSON input")
		}
		if d.data[d.pos] == ',' {
			d.pos++
			continue
		}
		if d.data[d.pos] == ']' {
			d.pos++
			*sp = s
			return nil
		}
		return d.err("invalid character after array element")
	}
}

func (d *decoder) decodeMapStringAny(mp *map[string]any, t reflect.Type) error {
	d.skipWS()
	if d.pos >= len(d.data) {
		return d.err("unexpected end of JSON input")
	}
	if d.data[d.pos] == 'n' {
		if err := d.literal("null"); err != nil {
			return err
		}
		*mp = nil
		return nil
	}
	if d.data[d.pos] != '{' {
		return &UnmarshalTypeError{Value: valueKindName(d.data[d.pos]), Type: t, Offset: int64(d.pos)}
	}
	d.pos++
	d.skipWS()
	m := *mp
	if m == nil {
		m = make(map[string]any, 4)
		*mp = m
	}
	if d.pos < len(d.data) && d.data[d.pos] == '}' {
		d.pos++
		return nil
	}
	for {
		d.skipWS()
		if d.pos >= len(d.data) || d.data[d.pos] != '"' {
			return d.err("invalid character looking for beginning of object key string")
		}
		key, err := d.string()
		if err != nil {
			return err
		}
		d.skipWS()
		if d.pos >= len(d.data) || d.data[d.pos] != ':' {
			return d.err("invalid character after object key")
		}
		d.pos++
		val, err := d.parseAny()
		if err != nil {
			return err
		}
		m[key] = val
		d.skipWS()
		if d.pos >= len(d.data) {
			return d.err("unexpected end of JSON input")
		}
		if d.data[d.pos] == ',' {
			d.pos++
			continue
		}
		if d.data[d.pos] == '}' {
			d.pos++
			return nil
		}
		return d.err("invalid character after object key:value pair")
	}
}

func (d *decoder) decodeMapStringString(mp *map[string]string, t reflect.Type) error {
	d.skipWS()
	if d.pos >= len(d.data) {
		return d.err("unexpected end of JSON input")
	}
	if d.data[d.pos] == 'n' {
		if err := d.literal("null"); err != nil {
			return err
		}
		*mp = nil
		return nil
	}
	if d.data[d.pos] != '{' {
		return &UnmarshalTypeError{Value: valueKindName(d.data[d.pos]), Type: t, Offset: int64(d.pos)}
	}
	d.pos++
	d.skipWS()
	m := *mp
	if m == nil {
		m = make(map[string]string, 4)
		*mp = m
	}
	if d.pos < len(d.data) && d.data[d.pos] == '}' {
		d.pos++
		return nil
	}
	for {
		d.skipWS()
		if d.pos >= len(d.data) || d.data[d.pos] != '"' {
			return d.err("invalid character looking for beginning of object key string")
		}
		key, err := d.string()
		if err != nil {
			return err
		}
		d.skipWS()
		if d.pos >= len(d.data) || d.data[d.pos] != ':' {
			return d.err("invalid character after object key")
		}
		d.pos++
		d.skipWS()
		if d.pos >= len(d.data) {
			return d.err("unexpected end of JSON input")
		}
		if d.data[d.pos] == 'n' {
			if err := d.literal("null"); err != nil {
				return err
			}
			m[key] = ""
		} else if d.data[d.pos] == '"' {
			val, err := d.string()
			if err != nil {
				return err
			}
			m[key] = val
		} else {
			return &UnmarshalTypeError{Value: valueKindName(d.data[d.pos]), Type: t.Elem(), Offset: int64(d.pos)}
		}
		d.skipWS()
		if d.pos >= len(d.data) {
			return d.err("unexpected end of JSON input")
		}
		if d.data[d.pos] == ',' {
			d.pos++
			continue
		}
		if d.data[d.pos] == '}' {
			d.pos++
			return nil
		}
		return d.err("invalid character after object key:value pair")
	}
}

func parseHex4(b []byte) (uint32, bool) {
	if len(b) < 4 {
		return 0, false
	}
	var val uint32
	for i := 0; i < 4; i++ {
		c := b[i]
		var d uint32
		switch {
		case c >= '0' && c <= '9':
			d = uint32(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint32(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			d = uint32(c - 'A' + 10)
		default:
			return 0, false
		}
		val = (val << 4) | d
	}
	return val, true
}

func appendUTF8Rune(buf []byte, r rune) []byte {
	return utf8.AppendRune(buf, r)
}

func decodeEscapedString(data []byte, start, pos int) (string, int, error) {
	var stackBuf [128]byte
	buf := stackBuf[:0]
	buf = append(buf, data[start:pos]...)
	for pos < len(data) {
		c := data[pos]
		if c == '"' {
			pos++
			return string(buf), pos, nil
		}
		if c != '\\' {
			s := pos
			for pos < len(data) && data[pos] != '"' && data[pos] != '\\' {
				if data[pos] < 0x20 {
					return "", pos, &SyntaxError{msg: "invalid character in string literal", Offset: int64(pos)}
				}
				pos++
			}
			buf = append(buf, data[s:pos]...)
			continue
		}
		pos++
		if pos >= len(data) {
			break
		}
		switch e := data[pos]; e {
		case '"', '\\', '/':
			buf = append(buf, e)
			pos++
		case 'b':
			buf = append(buf, '\b')
			pos++
		case 'f':
			buf = append(buf, '\f')
			pos++
		case 'n':
			buf = append(buf, '\n')
			pos++
		case 'r':
			buf = append(buf, '\r')
			pos++
		case 't':
			buf = append(buf, '\t')
			pos++
		case 'u':
			if pos+4 >= len(data) {
				return "", pos, &SyntaxError{msg: "invalid \\u escape", Offset: int64(pos)}
			}
			n, ok := parseHex4(data[pos+1 : pos+5])
			if !ok {
				return "", pos, &SyntaxError{msg: "invalid \\u escape", Offset: int64(pos)}
			}
			pos += 5
			r := rune(n)
			if utf16.IsSurrogate(r) {
				if pos+5 < len(data) && data[pos] == '\\' && data[pos+1] == 'u' {
					if n2, ok2 := parseHex4(data[pos+2 : pos+6]); ok2 {
						if dec := utf16.DecodeRune(r, rune(n2)); dec != unicodeReplacement {
							buf = utf8.AppendRune(buf, dec)
							pos += 6
							continue
						}
					}
				}
				buf = utf8.AppendRune(buf, unicodeReplacement)
				continue
			}
			buf = utf8.AppendRune(buf, r)
		default:
			return "", pos, &SyntaxError{msg: "invalid escape character", Offset: int64(pos)}
		}
	}
	return "", pos, &SyntaxError{msg: "unexpected end of JSON input", Offset: int64(pos)}
}
