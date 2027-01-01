package json

import (
	stdjson "encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

type chunkReader struct {
	s     string
	chunk int
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(c.s) == 0 {
		return 0, io.EOF
	}
	n := min(c.chunk, len(p), len(c.s))
	copy(p, c.s[:n])
	c.s = c.s[n:]
	return n, nil
}

func FuzzStreamDecoder(f *testing.F) {
	for _, s := range []string{`{"a":1} [1,2] "x" 12 true null`, `{"a":[1,{"b":2}]}{"c":3}`, ` 1 2 3`, `{"a":1`, `[1,2`, `tru`, `"abc`, `{"a":1} x`, `12e`, `[1,]`} {
		f.Add(s, uint8(3))
	}
	f.Fuzz(func(t *testing.T, in string, chunk uint8) {
		if len(in) > 2048 {
			t.Skip()
		}
		n := int(chunk%9) + 1
		d1 := NewDecoder(&chunkReader{in, n})
		d2 := stdjson.NewDecoder(&chunkReader{in, n})
		for i := 0; i < 32; i++ {
			var a, b any
			e1, e2 := d1.Decode(&a), d2.Decode(&b)
			if (e1 == nil) != (e2 == nil) {
				t.Fatalf("%q/%d #%d: %v vs %v", in, n, i, e1, e2)
			}
			if e1 != nil {
				if (e1 == io.EOF) != (e2 == io.EOF) || errors.Is(e1, io.ErrUnexpectedEOF) != errors.Is(e2, io.ErrUnexpectedEOF) {
					t.Fatalf("%q/%d #%d: eof class %v vs %v", in, n, i, e1, e2)
				}
				var s1 *SyntaxError
				var s2 *stdjson.SyntaxError
				if errors.As(e1, &s1) != errors.As(e2, &s2) || (s1 != nil && (s1.Error() != s2.Error() || s1.Offset != s2.Offset)) {
					t.Fatalf("%q/%d #%d: syntax %v (%d) vs %v (%d)", in, n, i, e1, offsetOf(s1), e2, offsetOf2(s2))
				}
				return
			}
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("%q/%d #%d: %#v vs %#v", in, n, i, a, b)
			}
			if d1.InputOffset() != d2.InputOffset() {
				t.Fatalf("%q/%d #%d: offset %d vs %d", in, n, i, d1.InputOffset(), d2.InputOffset())
			}
		}
	})
}

func offsetOf(e *SyntaxError) int64 {
	if e == nil {
		return -1
	}
	return e.Offset
}
func offsetOf2(e *stdjson.SyntaxError) int64 {
	if e == nil {
		return -1
	}
	return e.Offset
}

func FuzzTokenStream(f *testing.F) {
	// token error text differs between encoding/json v1 and v2
	for _, s := range []string{`{"a":[1,"x",null,true,{"b":2.5}],"c":{}} []`, `[1,2,3]`, `{"a":1,"b":2}`, `[{]`, `{"a" 1}`, `[1 2]`} {
		f.Add(s, uint8(2))
	}
	f.Fuzz(func(t *testing.T, in string, chunk uint8) {
		requireStdV1(t)
		if len(in) > 1024 {
			t.Skip()
		}
		n := int(chunk%5) + 1
		d1 := NewDecoder(&chunkReader{in, n})
		d2 := stdjson.NewDecoder(&chunkReader{in, n})
		for i := 0; i < 64; i++ {
			k1, e1 := d1.Token()
			k2, e2 := d2.Token()
			if (e1 == nil) != (e2 == nil) {
				t.Fatalf("%q #%d: %v vs %v", in, i, e1, e2)
			}
			if e1 != nil {
				if e1.Error() != e2.Error() {
					t.Fatalf("%q #%d: msg %v vs %v", in, i, e1, e2)
				}
				return
			}
			if !reflect.DeepEqual(normTok(k1), normTok(k2)) {
				t.Fatalf("%q #%d: %#v vs %#v", in, i, k1, k2)
			}
			if d1.More() != d2.More() {
				t.Fatalf("%q #%d: More differs", in, i)
			}
			if strings.Contains(in, "\x00") {
				return
			}
		}
	})
}
