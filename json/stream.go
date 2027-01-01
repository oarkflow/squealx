package json

import (
	"bytes"
	"io"
	"reflect"
	"unsafe"
)

// Decoder reads and decodes JSON values from an input stream. It follows
// encoding/json's Decoder, including the Token/More token API, but frames each
// value incrementally (bytes are examined once, however small the reads) and
// decodes it with the fast validated-input decoder.
type Decoder struct {
	r       io.Reader
	buf     []byte
	scanp   int   // start of unread data in buf
	scanned int64 // amount of data already consumed before buf[0]
	err     error // sticky read/syntax error

	tokenState int
	tokenStack []int

	useNumber bool
	disallow  bool
}

// NewDecoder returns a new decoder that reads from r.
func NewDecoder(r io.Reader) *Decoder { return &Decoder{r: r} }

// UseNumber causes the Decoder to unmarshal a number into an interface value as a Number instead of a float64.
func (dec *Decoder) UseNumber() { dec.useNumber = true }

// DisallowUnknownFields causes the Decoder to return an error when the destination is a struct and the input contains object keys which do not match any non-ignored, exported fields in the destination.
func (dec *Decoder) DisallowUnknownFields() { dec.disallow = true }

// Decode reads the next JSON-encoded value from its input and stores it in the value pointed to by v.
func (dec *Decoder) Decode(v any) error {
	frame, err := dec.nextValue()
	if err != nil {
		return err
	}
	// A decode error does not poison the stream: a complete value was consumed.
	err = unmarshalValid(frame, v, dec.useNumber, dec.disallow)
	dec.tokenValueEnd()
	return err
}

// nextValue prepares token state, then reads one complete, validated JSON
// value from the stream and returns its bytes (valid until the next read).
func (dec *Decoder) nextValue() ([]byte, error) {
	if dec.err != nil {
		return nil, dec.err
	}
	if err := dec.tokenPrepareForDecode(); err != nil {
		return nil, err
	}
	if !dec.tokenValueAllowed() {
		return nil, &SyntaxError{msg: "not at beginning of value", Offset: dec.InputOffset()}
	}
	n, err := dec.readValue()
	if err != nil {
		return nil, err
	}
	frame := dec.buf[dec.scanp : dec.scanp+n]
	dec.scanp += n
	return frame, nil
}

// Buffered returns a reader of the data remaining in the Decoder's buffer.
func (dec *Decoder) Buffered() io.Reader { return bytes.NewReader(dec.buf[dec.scanp:]) }

// InputOffset returns the input stream byte offset of the current decoder position.
func (dec *Decoder) InputOffset() int64 { return dec.scanned + int64(dec.scanp) }

// framer finds the end of the next JSON value in a byte stream without
// validating it; validation happens once the value is framed.
type framer struct {
	n      int // bytes of the unread data already examined
	mode   uint8
	depth  int
	inStr  bool
	esc    bool
	litEnd int // for true/false/null: total length including leading space
	num    uint8
}

// number-literal scanner states (mirroring the JSON number grammar)
const (
	nsNeg = iota + 1
	ns0
	ns1
	nsDot
	nsDot0
	nsE
	nsESign
	nsE0
)

const (
	frameStart = iota
	frameContainer
	frameString
	frameScalar
	frameLiteral
)

// scan examines b[f.n:] and reports whether the value is complete, and if so
// its end offset. A number at the very end of b is incomplete until more data
// (or EOF) shows where it stops.
func (f *framer) scan(b []byte) (end int, done bool) {
	i := f.n
	for i < len(b) {
		c := b[i]
		switch f.mode {
		case frameStart:
			switch c {
			case ' ', '\t', '\r', '\n':
				i++
			case '{', '[':
				f.mode, f.depth = frameContainer, 1
				i++
			case '"':
				f.mode = frameString
				i++
			case 't', 'n':
				f.mode, f.litEnd = frameLiteral, i+4
				i++
			case 'f':
				f.mode, f.litEnd = frameLiteral, i+5
				i++
			case '-':
				f.mode, f.num = frameScalar, nsNeg
				i++
			case '0':
				f.mode, f.num = frameScalar, ns0
				i++
			case '1', '2', '3', '4', '5', '6', '7', '8', '9':
				f.mode, f.num = frameScalar, ns1
				i++
			default:
				// Not the start of any value: frame the byte so that
				// validation reports the syntax error at it.
				f.n = i + 1
				return i + 1, true
			}
		case frameContainer:
			if f.inStr {
				if f.esc {
					f.esc = false
				} else if c == '\\' {
					f.esc = true
				} else if c == '"' {
					f.inStr = false
				}
				i++
				continue
			}
			switch c {
			case '"':
				f.inStr = true
			case '{', '[':
				f.depth++
				if f.depth > maxNestingDepth {
					// Too deep to ever be valid: stop reading so an endless
					// "[[[[..." stream cannot exhaust memory; validation
					// reports the exceeded-depth error.
					f.n = i + 1
					return i + 1, true
				}
			case '}', ']':
				f.depth--
				if f.depth == 0 {
					f.n = i + 1
					return i + 1, true
				}
			}
			i++
		case frameString:
			if f.esc {
				f.esc = false
			} else if c == '\\' {
				f.esc = true
			} else if c == '"' {
				f.n = i + 1
				return i + 1, true
			}
			i++
		case frameLiteral:
			if i+1 >= f.litEnd {
				f.n = f.litEnd
				return f.litEnd, true
			}
			i++
		case frameScalar:
			isDigit := '0' <= c && c <= '9'
			switch f.num {
			case nsNeg:
				switch {
				case c == '0':
					f.num = ns0
				case isDigit:
					f.num = ns1
				default:
					f.n = i + 1
					return i + 1, true
				}
			case ns1, ns0:
				switch {
				case f.num == ns1 && isDigit:
				case c == '.':
					f.num = nsDot
				case c == 'e' || c == 'E':
					f.num = nsE
				default:
					f.n = i
					return i, true
				}
			case nsDot:
				if !isDigit {
					f.n = i + 1
					return i + 1, true
				}
				f.num = nsDot0
			case nsDot0:
				switch {
				case isDigit:
				case c == 'e' || c == 'E':
					f.num = nsE
				default:
					f.n = i
					return i, true
				}
			case nsE:
				switch {
				case c == '+' || c == '-':
					f.num = nsESign
				case isDigit:
					f.num = nsE0
				default:
					f.n = i + 1
					return i + 1, true
				}
			case nsESign:
				if !isDigit {
					f.n = i + 1
					return i + 1, true
				}
				f.num = nsE0
			case nsE0:
				if !isDigit {
					f.n = i
					return i, true
				}
			}
			i++
		}
	}
	f.n = i
	return 0, false
}

// readValue reads one value into dec.buf and returns its length measured
// from dec.scanp (leading whitespace included).
func (dec *Decoder) readValue() (int, error) {
	f := framer{}
	var readErr error
	for {
		b := dec.buf[dec.scanp:]
		if end, done := f.scan(b); done {
			return dec.validateFrame(end)
		}
		if readErr != nil {
			// The input ended (or failed) before the value was complete.
			if readErr == io.EOF {
				if !nonSpace(b) {
					dec.err = io.EOF
					return 0, io.EOF
				}
				switch err := checkPrefix(b); {
				case err == nil:
					return dec.validateFrame(len(b)) // e.g. a number ended by EOF
				default:
					if se, ok := err.(*SyntaxError); ok {
						se.Offset += dec.scanned + int64(dec.scanp)
					}
					readErr = err
				}
			}
			dec.err = readErr
			return 0, readErr
		}
		readErr = dec.refill()
	}
}

func (dec *Decoder) validateFrame(end int) (int, error) {
	frame := dec.buf[dec.scanp : dec.scanp+end]
	if !Valid(frame) {
		err := checkValid(frame)
		if se, ok := err.(*SyntaxError); ok {
			se.Offset += dec.scanned + int64(dec.scanp)
		} else if err == nil {
			err = &SyntaxError{msg: "invalid JSON", Offset: dec.InputOffset()}
		}
		dec.err = err
		return 0, err
	}
	return end, nil
}

func nonSpace(b []byte) bool {
	for _, c := range b {
		if !isSpace(c) {
			return true
		}
	}
	return false
}

// refill reads more data into the buffer, compacting consumed bytes first.
func (dec *Decoder) refill() error {
	if dec.scanp > 0 {
		dec.scanned += int64(dec.scanp)
		n := copy(dec.buf, dec.buf[dec.scanp:])
		dec.buf = dec.buf[:n]
		dec.scanp = 0
	}
	const minRead = 512
	if cap(dec.buf)-len(dec.buf) < minRead {
		newBuf := make([]byte, len(dec.buf), 2*cap(dec.buf)+minRead)
		copy(newBuf, dec.buf)
		dec.buf = newBuf
	}
	n, err := dec.r.Read(dec.buf[len(dec.buf):cap(dec.buf)])
	dec.buf = dec.buf[:len(dec.buf)+n]
	return err
}

// ---- token API (port of encoding/json's token state machine) ----

const (
	tokenTopValue = iota
	tokenArrayStart
	tokenArrayValue
	tokenArrayComma
	tokenObjectStart
	tokenObjectKey
	tokenObjectColon
	tokenObjectValue
	tokenObjectComma
)

func (dec *Decoder) tokenPrepareForDecode() error {
	switch dec.tokenState {
	case tokenArrayComma:
		c, err := dec.peek()
		if err != nil {
			return err
		}
		if c != ',' {
			return &SyntaxError{msg: "expected comma after array element", Offset: dec.InputOffset()}
		}
		dec.scanp++
		dec.tokenState = tokenArrayValue
	case tokenObjectColon:
		c, err := dec.peek()
		if err != nil {
			return err
		}
		if c != ':' {
			return &SyntaxError{msg: "expected colon after object key", Offset: dec.InputOffset()}
		}
		dec.scanp++
		dec.tokenState = tokenObjectValue
	}
	return nil
}

func (dec *Decoder) tokenValueAllowed() bool {
	switch dec.tokenState {
	case tokenTopValue, tokenArrayStart, tokenArrayValue, tokenObjectValue:
		return true
	}
	return false
}

func (dec *Decoder) tokenValueEnd() {
	switch dec.tokenState {
	case tokenArrayStart, tokenArrayValue:
		dec.tokenState = tokenArrayComma
	case tokenObjectValue:
		dec.tokenState = tokenObjectComma
	}
}

// Token returns the next JSON token in the input stream. At the end of the input stream, Token returns nil, io.EOF.
func (dec *Decoder) Token() (Token, error) {
	for {
		c, err := dec.peek()
		if err != nil {
			return nil, err
		}
		switch c {
		case '[':
			if !dec.tokenValueAllowed() {
				return dec.tokenError(c)
			}
			dec.scanp++
			dec.tokenStack = append(dec.tokenStack, dec.tokenState)
			dec.tokenState = tokenArrayStart
			return Delim('['), nil
		case ']':
			if dec.tokenState != tokenArrayStart && dec.tokenState != tokenArrayComma {
				return dec.tokenError(c)
			}
			dec.scanp++
			dec.tokenState = dec.tokenStack[len(dec.tokenStack)-1]
			dec.tokenStack = dec.tokenStack[:len(dec.tokenStack)-1]
			dec.tokenValueEnd()
			return Delim(']'), nil
		case '{':
			if !dec.tokenValueAllowed() {
				return dec.tokenError(c)
			}
			dec.scanp++
			dec.tokenStack = append(dec.tokenStack, dec.tokenState)
			dec.tokenState = tokenObjectStart
			return Delim('{'), nil
		case '}':
			if dec.tokenState != tokenObjectStart && dec.tokenState != tokenObjectComma {
				return dec.tokenError(c)
			}
			dec.scanp++
			dec.tokenState = dec.tokenStack[len(dec.tokenStack)-1]
			dec.tokenStack = dec.tokenStack[:len(dec.tokenStack)-1]
			dec.tokenValueEnd()
			return Delim('}'), nil
		case ':':
			if dec.tokenState != tokenObjectColon {
				return dec.tokenError(c)
			}
			dec.scanp++
			dec.tokenState = tokenObjectValue
			continue
		case ',':
			if dec.tokenState == tokenArrayComma {
				dec.scanp++
				dec.tokenState = tokenArrayValue
				continue
			}
			if dec.tokenState == tokenObjectComma {
				dec.scanp++
				dec.tokenState = tokenObjectKey
				continue
			}
			return dec.tokenError(c)
		case '"':
			if dec.tokenState == tokenObjectStart || dec.tokenState == tokenObjectKey {
				var x string
				old := dec.tokenState
				dec.tokenState = tokenTopValue
				err := dec.Decode(&x)
				dec.tokenState = old
				if err != nil {
					return nil, err
				}
				dec.tokenState = tokenObjectColon
				return x, nil
			}
			fallthrough
		default:
			if !dec.tokenValueAllowed() {
				return dec.tokenError(c)
			}
			var x any
			if err := dec.Decode(&x); err != nil {
				return nil, err
			}
			return x, nil
		}
	}
}

func (dec *Decoder) tokenError(c byte) (Token, error) {
	var context string
	switch dec.tokenState {
	case tokenTopValue:
		context = " looking for beginning of value"
	case tokenArrayStart, tokenArrayValue, tokenObjectValue:
		context = " looking for beginning of value"
	case tokenArrayComma:
		context = " after array element"
	case tokenObjectKey:
		context = " looking for beginning of object key string"
	case tokenObjectColon:
		context = " after object key"
	case tokenObjectComma:
		context = " after object key:value pair"
	}
	return nil, &SyntaxError{msg: "invalid character " + quoteChar(c) + context, Offset: dec.InputOffset()}
}

// More reports whether there is another element in the current array or object being parsed.
func (dec *Decoder) More() bool {
	c, err := dec.peek()
	return err == nil && c != ']' && c != '}'
}

func (dec *Decoder) peek() (byte, error) {
	var err error
	for {
		for i := dec.scanp; i < len(dec.buf); i++ {
			c := dec.buf[i]
			if isSpace(c) {
				continue
			}
			dec.scanp = i
			return c, nil
		}
		if err != nil {
			return 0, err
		}
		err = dec.refill()
	}
}

// ---- TypedDecoder ----

// TypedDecoder reads and decodes JSON values of type T from an input stream
// using a decoder compiled once for T.
type TypedDecoder[T any] struct {
	dec      *Decoder
	t        reflect.Type
	cs       *compiledDecStruct
	fn       decFunc
	isStruct bool
	isAny    bool
}

// NewTypedDecoder returns a new TypedDecoder that reads from r.
func NewTypedDecoder[T any](r io.Reader) *TypedDecoder[T] {
	d := &TypedDecoder[T]{dec: NewDecoder(r), t: reflect.TypeFor[T]()}
	if d.t == nil || (d.t.Kind() == reflect.Interface && d.t.NumMethod() == 0) {
		d.isAny = true
	} else if d.t.Kind() == reflect.Struct && !typeImplementsUnmarshaler(reflect.PointerTo(d.t)) && !typeImplementsUnmarshaler(d.t) && !typeImplementsTextUnmarshaler(reflect.PointerTo(d.t)) {
		d.cs = getCompiledDecStruct(d.t)
		d.isStruct = true
	} else {
		d.fn = compileDecoder(d.t)
	}
	return d
}

// UseNumber causes the decoder to unmarshal a number into an interface{} as a Number instead of a float64.
func (d *TypedDecoder[T]) UseNumber() { d.dec.UseNumber() }

// DisallowUnknownFields causes the decoder to return an error when the destination is a struct and the input contains unknown object keys.
func (d *TypedDecoder[T]) DisallowUnknownFields() { d.dec.DisallowUnknownFields() }

// Buffered returns a reader of the data remaining in the decoder's buffer.
func (d *TypedDecoder[T]) Buffered() io.Reader { return d.dec.Buffered() }

// More reports whether there is another element in the current array or object being parsed.
func (d *TypedDecoder[T]) More() bool { return d.dec.More() }

// Decode reads the next JSON-encoded value from its input and stores it in v.
func (d *TypedDecoder[T]) Decode(v *T) error {
	if v == nil {
		return &InvalidUnmarshalError{Type: reflect.PointerTo(d.t)}
	}
	frame, err := d.dec.nextValue()
	if err != nil {
		return err
	}
	err = d.decodeFrame(frame, v)
	d.dec.tokenValueEnd()
	return err
}

func (d *TypedDecoder[T]) decodeFrame(data []byte, v *T) error {
	dec := decoder{data: data, useNumber: d.dec.useNumber, disallowUnknown: d.dec.disallow}
	dec.skipWS()
	var err error
	switch {
	case d.isAny:
		var val any
		val, err = dec.parseAny()
		if err == nil {
			*(*any)(unsafe.Pointer(v)) = val
		}
	case d.isStruct:
		switch dec.data[dec.pos] {
		case 'n':
			dec.pos += 4
		case '{':
			err = dec.decodeCompiledStruct(d.cs, unsafe.Pointer(v))
		default:
			kind := valueKindName(dec.data[dec.pos])
			end, _ := scanValue(dec.data, dec.pos)
			dec.pos = end
			dec.typeError(kind, d.t)
		}
	default:
		err = d.fn(&dec, unsafe.Pointer(v))
	}
	if err != nil {
		return err
	}
	return dec.saved
}
