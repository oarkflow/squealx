package json

import (
	"bytes"
	"io"
	"reflect"
	"unsafe"
)

// MarshalTyped returns the JSON encoding of v without boxing v into any.
func MarshalTyped[T any](v T) ([]byte, error) {
	bp := bufPool.Get().(*[]byte)
	buf := (*bp)[:0]
	buf, err := appendTyped(buf, &v, flagHTML)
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

// MarshalAppendTyped appends the JSON encoding of v to buf without boxing v into any.
func MarshalAppendTyped[T any](buf []byte, v T) ([]byte, error) {
	return appendTyped(buf, &v, flagHTML)
}

func appendTyped[T any](buf []byte, vp *T, escapeHTML encFlags) ([]byte, error) {
	t := reflect.TypeFor[T]()
	if t == nil {
		return append(buf, "null"...), nil
	}
	if !typeImplementsMarshaler(t) {
		switch t.Kind() {
		case reflect.Struct:
			return appendCompiledStruct(buf, getCompiledStruct(t), unsafe.Pointer(vp), escapeHTML)
		case reflect.Pointer:
			if t.Elem().Kind() == reflect.Struct {
				ptr := *(*unsafe.Pointer)(unsafe.Pointer(vp))
				if ptr == nil {
					return append(buf, "null"...), nil
				}
				return appendCompiledStruct(buf, getCompiledStruct(t.Elem()), ptr, escapeHTML|flagAddr)
			}
		case reflect.Map:
			if t == mapStringAnyType {
				m := *(*map[string]any)(unsafe.Pointer(vp))
				if m == nil {
					return append(buf, "null"...), nil
				}
				return appendMapAny(buf, m, escapeHTML)
			}
			if t == mapStringStringType {
				m := *(*map[string]string)(unsafe.Pointer(vp))
				if m == nil {
					return append(buf, "null"...), nil
				}
				return appendMapString(buf, m, escapeHTML), nil
			}
		case reflect.Slice:
			if t == sliceStringType {
				ss := *(*[]string)(unsafe.Pointer(vp))
				if ss == nil {
					return append(buf, "null"...), nil
				}
				buf = append(buf, '[')
				for i, s := range ss {
					if i > 0 {
						buf = append(buf, ',')
					}
					buf = appendString(buf, s, escapeHTML)
				}
				return append(buf, ']'), nil
			}
			if t == sliceByteType {
				b := *(*[]byte)(unsafe.Pointer(vp))
				if b == nil {
					return append(buf, "null"...), nil
				}
				return appendBase64(buf, b), nil
			}
		case reflect.String:
			if !isNumberType(t) {
				return appendString(buf, *(*string)(unsafe.Pointer(vp)), escapeHTML), nil
			}
		}
	}
	return compileEncoder(t)(buf, unsafe.Pointer(vp), escapeHTML)
}

// UnmarshalTyped parses JSON-encoded data and stores the result in v without boxing v into any.
func UnmarshalTyped[T any](data []byte, v *T) error {
	return unmarshalTypedOptions(data, v, false, false)
}

func unmarshalTypedOptions[T any](data []byte, v *T, useNumber, disallowUnknown bool) error {
	t := reflect.TypeFor[T]()
	if !Valid(data) {
		if err := checkValid(data); err != nil {
			return err
		}
		return &SyntaxError{msg: "invalid JSON", Offset: 0}
	}
	if v == nil {
		return &InvalidUnmarshalError{Type: reflect.PointerTo(t)}
	}
	d := decoder{data: data, useNumber: useNumber, disallowUnknown: disallowUnknown}
	d.skipWS()
	if err := decodeTyped(&d, t, unsafe.Pointer(v)); err != nil {
		return err
	}
	return d.saved
}

func decodeTyped(d *decoder, t reflect.Type, p unsafe.Pointer) error {
	if t == nil || (t.Kind() == reflect.Interface && t.NumMethod() == 0) {
		val, err := d.parseAny()
		if err != nil {
			return err
		}
		*(*any)(p) = val
		return nil
	}
	if t.Kind() == reflect.Struct && !typeImplementsUnmarshaler(reflect.PointerTo(t)) && !typeImplementsUnmarshaler(t) && !typeImplementsTextUnmarshaler(reflect.PointerTo(t)) {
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
	if t == mapStringAnyType {
		return d.decodeMapStringAny((*map[string]any)(p), t)
	}
	if t == mapStringStringType {
		return d.decodeMapStringString((*map[string]string)(p), t)
	}
	if t == sliceStringType {
		return d.decodeStringSlice((*[]string)(p), t)
	}
	return compileDecoder(t)(d, p)
}

// TypedEncoder writes JSON values of type T to an output stream with pre-compiled encoding.
type TypedEncoder[T any] struct {
	w          io.Writer
	escapeHTML bool
	indentPfx  string
	indent     string
	cs         *compiledStruct
	enc        encFunc
	isStruct   bool
	isPtrStr   bool
}

// NewTypedEncoder returns a new TypedEncoder that writes to w.
func NewTypedEncoder[T any](w io.Writer) *TypedEncoder[T] {
	e := &TypedEncoder[T]{w: w, escapeHTML: true}
	t := reflect.TypeFor[T]()
	if t != nil && !typeImplementsMarshaler(t) {
		if t.Kind() == reflect.Struct {
			e.cs = getCompiledStruct(t)
			e.isStruct = true
			return e
		}
		if t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Struct {
			e.cs = getCompiledStruct(t.Elem())
			e.isPtrStr = true
			return e
		}
	}
	if t != nil {
		e.enc = compileEncoder(t)
	}
	return e
}

// SetEscapeHTML specifies whether problematic HTML characters should be escaped.
func (e *TypedEncoder[T]) SetEscapeHTML(on bool) { e.escapeHTML = on }

// SetIndent instructs the encoder to format each subsequent encoded value as if indented.
func (e *TypedEncoder[T]) SetIndent(prefix, indent string) {
	e.indentPfx, e.indent = prefix, indent
}

// Encode writes the JSON encoding of v to the stream, followed by a newline character.
func (e *TypedEncoder[T]) Encode(v T) error {
	return e.EncodePtr(&v)
}

// EncodePtr writes the JSON encoding of *v to the stream, followed by a newline character.
// Avoids copying large T values on the call.
func (e *TypedEncoder[T]) EncodePtr(v *T) error {
	bp := bufPool.Get().(*[]byte)
	b := (*bp)[:0]
	var err error
	switch {
	case e.isStruct:
		b, err = appendCompiledStruct(b, e.cs, unsafe.Pointer(v), htmlFlags(e.escapeHTML)|flagAddr)
	case e.isPtrStr:
		ptr := *(*unsafe.Pointer)(unsafe.Pointer(v))
		if ptr == nil {
			b = append(b, "null"...)
		} else {
			b, err = appendCompiledStruct(b, e.cs, ptr, htmlFlags(e.escapeHTML)|flagAddr)
		}
	case e.enc != nil:
		b, err = e.enc(b, unsafe.Pointer(v), htmlFlags(e.escapeHTML))
	default:
		b = append(b, "null"...)
	}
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
