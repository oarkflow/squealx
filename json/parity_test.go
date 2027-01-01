package json

import (
	"bytes"
	stdjson "encoding/json"
	"errors"
	"io"
	"math"
	"math/big"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

// ---- types exercising tag / embedding / marshaler rules ----

type pBase struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}
type pBase2 struct {
	ID    int `json:"id"` //nolint // conflicts with pBase.ID at same depth -> both dropped
	Extra int
}
type pTagged struct{ X int }
type pEmbedPtr struct{ Y int }
type pUnexpEmbedded struct{ Z int }

type pEmb struct {
	pBase
	pBase2
	pTagged `json:"tagged"`
	*pEmbedPtr
	pUnexpEmbedded
	Shadow int `json:"name"` // shallower wins over pBase.Name
}
type PExported struct{ Q int }
type pWithExported struct {
	PExported
	A int
}
type pIface interface{ M() }
type pZero struct {
	T   time.Time       `json:"t,omitzero"`
	T2  time.Time       `json:"t2,omitempty"`
	S   []int           `json:"s,omitzero"`
	I   int             `json:"i,omitzero"`
	P   *int            `json:"p,omitzero"`
	A   [0]int          `json:"a,omitempty"`
	St  struct{ X int } `json:"st,omitzero"`
	St2 struct{ X int } `json:"st2,omitempty"`
}
type pOmit struct {
	B   bool           `json:"b,omitempty"`
	I   int8           `json:"i,omitempty"`
	U   uint           `json:"u,omitempty"`
	F   float64        `json:"f,omitempty"`
	S   string         `json:"s,omitempty"`
	Sl  []int          `json:"sl,omitempty"`
	M   map[string]int `json:"m,omitempty"`
	P   *int           `json:"p,omitempty"`
	If  any            `json:"if,omitempty"`
	Arr [2]int         `json:"arr,omitempty"`
	ES  []int          `json:"es,omitempty"`
	EM  map[string]int `json:"em,omitempty"`
}
type pStrOpt struct {
	I  int     `json:"i,string"`
	U  uint8   `json:"u,string"`
	F  float64 `json:"f,string"`
	B  bool    `json:"b,string"`
	S  string  `json:"s,string"`
	P  *int    `json:"p,string"`
	Sl []int   `json:"sl,string"` // option ignored
	OE int     `json:",omitempty,string"`
}
type pFold struct {
	FooBar int
	Baz    string `json:"bAz"`
}
type pValMarsh struct{ V int }

func (p pValMarsh) MarshalJSON() ([]byte, error) { return []byte(`"val"`), nil }

type pPtrMarsh struct{ V int }

func (p *pPtrMarsh) MarshalJSON() ([]byte, error) { return []byte(`"ptr"`), nil }

type pTextM struct{ V int }

func (p pTextM) MarshalText() ([]byte, error) { return []byte("txt<&>"), nil }
func (p *pTextM) UnmarshalText(b []byte) error {
	if string(b) == "bad" {
		return errors.New("bad text")
	}
	p.V = len(b)
	return nil
}

type pBothM struct{}

func (pBothM) MarshalJSON() ([]byte, error) { return []byte(`"json"`), nil }
func (pBothM) MarshalText() ([]byte, error) { return []byte("text"), nil }

type pUnm struct{ Got string }

func (p *pUnm) UnmarshalJSON(b []byte) error { p.Got = string(b); return nil }

type pErrMarsh struct{}

func (pErrMarsh) MarshalJSON() ([]byte, error) { return nil, errors.New("boom") }

type pBadMarsh struct{}

func (pBadMarsh) MarshalJSON() ([]byte, error) { return []byte(`{bad`), nil }

type pMyBytes []byte
type pMyByteElem uint8
type pByteElems []pMyByteElem
type pStrKey string
type pIntKey int16
type pTextKey struct{ A, B string }

func (k pTextKey) MarshalText() ([]byte, error) { return []byte(k.A + "|" + k.B), nil }
func (k *pTextKey) UnmarshalText(b []byte) error {
	p := strings.SplitN(string(b), "|", 2)
	if len(p) != 2 {
		return errors.New("bad key")
	}
	k.A, k.B = p[0], p[1]
	return nil
}

type pAnonField struct {
	A struct {
		B int `json:"b"`
	} `json:"a"`
	C []struct{ D int } `json:"c"`
}
type pSelf struct {
	Name string
	Kids []pSelf
	Next *pSelf
	M    map[string]pSelf
}

func TestParityMarshal(t *testing.T) {
	requireStdV1(t)
	i1 := 1
	ip := &i1
	var nilPtrMarsh *pPtrMarsh
	bigf, _ := new(big.Int).SetString("123456789012345678901234567890", 10)
	ipv := net.ParseIP("1.2.3.4")
	vals := []any{
		pEmb{pBase: pBase{1, "n"}, pBase2: pBase2{2, 3}, pTagged: pTagged{4}, pEmbedPtr: &pEmbedPtr{5}, pUnexpEmbedded: pUnexpEmbedded{6}, Shadow: 7},
		pEmb{}, &pEmb{pEmbedPtr: nil},
		pWithExported{PExported{1}, 2},
		pZero{}, pZero{T: time.Unix(1, 0).UTC(), S: []int{}, I: 1, P: ip},
		pOmit{}, pOmit{B: true, I: -1, U: 1, F: 0.5, S: "x", Sl: []int{1}, M: map[string]int{"a": 1}, P: ip, If: 0, Arr: [2]int{0, 1}, ES: []int{}, EM: map[string]int{}},
		pStrOpt{I: 1, U: 2, F: 3.5, B: true, S: "q\"x", P: ip, Sl: []int{1}, OE: 0}, pStrOpt{},
		pFold{1, "x"},
		pValMarsh{1}, &pValMarsh{1}, []pValMarsh{{1}}, map[string]pValMarsh{"a": {1}}, struct{ V pValMarsh }{},
		pPtrMarsh{1}, &pPtrMarsh{1}, []pPtrMarsh{{1}}, []*pPtrMarsh{{1}, nil}, struct{ V pPtrMarsh }{}, struct{ V *pPtrMarsh }{}, nilPtrMarsh,
		map[string]pPtrMarsh{"a": {1}}, map[string]*pPtrMarsh{"a": {1}},
		pTextM{1}, &pTextM{1}, []pTextM{{1}}, map[string]pTextM{"k": {1}}, struct{ V pTextM }{}, struct {
			V pTextM `json:",omitempty"`
		}{},
		pBothM{}, []pBothM{{}},
		pMyBytes("abc"), pMyBytes(nil), pByteElems{1, 2}, [3]byte{1, 2, 3}, [3]pMyByteElem{1, 2, 3}, []uint8{}, struct{ B []byte }{},
		map[pStrKey]int{"b": 1, "a": 2}, map[pIntKey]int{-3: 1, 10: 2, 2: 3}, map[uint8]bool{3: true, 1: false},
		map[pTextKey]int{{"a", "b"}: 1, {"c", "d"}: 2},
		pAnonField{}, pSelf{Name: "r", Kids: []pSelf{{Name: "k"}}, Next: &pSelf{Name: "n"}, M: map[string]pSelf{"x": {}}},
		[]any{1, "a", nil, true, 1.5, []int{1}, map[string]any{"a": nil}, pBase{}},
		// numbers
		0.0, -0.0, 1.0, 1e20, 1e21, 1e-6, 1e-7, 123456789.123456789, math.MaxFloat64, math.SmallestNonzeroFloat64, float32(16777216), float32(1e-7), float32(3.4e38),
		int8(-128), uint64(1 << 63), int64(-1 << 63), uintptr(5), complexFree(),
		bigf, time.Second, time.Date(2024, 2, 29, 12, 0, 0, 123456789, time.FixedZone("x", 3600)), ipv,
		// strings
		"\u2028\u2029", "\x7f", "\U0001F600", "a\tb\nc\rd\be\ff", "</script>", "\xed\xa0\x80", "\xf4\x90\x80\x80",
		// nil-ish
		[]int(nil), map[string]int(nil), (*int)(nil), any(nil), struct{ A any }{}, struct{ A []int }{}, struct{ A *int }{}, [0]int{},
		struct{ A, b int }{1, 2}, struct {
			A int `json:"-"`
		}{1}, struct {
			A int `json:"-,"`
		}{1}, struct {
			A int `json:"a b"`
		}{1}, struct {
			A int `json:"a\"b"`
		}{1},
		struct {
			A int `json:"<x>"`
		}{1}, struct {
			A int `json:"é"`
		}{1}, struct {
			A int `json:",omitempty"`
		}{},
		struct {
			A int `json:"a,omitempty,string"`
		}{5}, struct {
			A int `json:"a,"`
		}{1},
		ptrTo(ptrTo(ip)), []*int{ip, nil}, map[string]*int{"a": nil},
	}
	for i, v := range vals {
		got, err := Marshal(v)
		want, werr := stdjson.Marshal(v)
		if (err == nil) != (werr == nil) {
			t.Errorf("#%d %T: err mismatch got %v want %v", i, v, err, werr)
			continue
		}
		if err == nil && !bytes.Equal(got, want) {
			t.Errorf("#%d %T:\n got  %s\n want %s", i, v, got, want)
		}
		if err == nil {
			g2, _ := MarshalIndent(v, "> ", "\t")
			w2, _ := stdjson.MarshalIndent(v, "> ", "\t")
			if !bytes.Equal(g2, w2) {
				t.Errorf("#%d %T indent:\n got  %s\n want %s", i, v, g2, w2)
			}
		}
	}
	for i, v := range []any{pErrMarsh{}, pBadMarsh{}, []pErrMarsh{{}}, map[string]pBadMarsh{"a": {}}, struct{ X pErrMarsh }{}, make(chan int), complex(1, 2), map[bool]int{true: 1}, func() {}, struct{ C chan int }{}, math.NaN(), []any{math.Inf(-1)}, map[string]float32{"a": float32(math.NaN())}} {
		_, err := Marshal(v)
		_, werr := stdjson.Marshal(v)
		if (err == nil) != (werr == nil) {
			t.Errorf("err#%d %T: got %v want %v", i, v, err, werr)
			continue
		}
		if err != nil && typeName(err) != typeName(werr) {
			t.Errorf("err#%d %T: error type %T, want %T (%v / %v)", i, v, err, werr, err, werr)
		}
	}
}

func complexFree() any    { return struct{ F float32 }{1.0 / 3} }
func ptrTo[T any](v T) *T { return &v }

func TestParityUnmarshalErrors(t *testing.T) {
	requireStdV1(t)
	type tgt struct {
		I  int
		S  string
		B  bool
		F  float32
		A  [2]int
		Sl []string
		M  map[string]int
		P  *pBase
		In struct{ X uint8 }
	}
	inputs := []string{`{"I":"x"}`, `{"S":1}`, `{"B":"true"}`, `{"F":"1"}`, `{"A":{}}`, `{"Sl":[1]}`, `{"M":{"a":"b"}}`, `{"P":[]}`, `{"In":{"X":300}}`, `{"I":1.5}`, `{"I":1e2}`,
		`{"I":99999999999999999999}`, `[]`, `1`, `"s"`, `{"F":1e50}`, `{"I":null,"S":null}`, `{"Sl":[null,"a"]}`, `{"A":[1,2,3]}`, `{"A":[1]}`, `{"I":-}`, `{"I":1,}`}
	for _, in := range inputs {
		var a, b tgt
		e1, e2 := Unmarshal([]byte(in), &a), stdjson.Unmarshal([]byte(in), &b)
		if (e1 == nil) != (e2 == nil) {
			t.Errorf("%s: got %v want %v", in, e1, e2)
			continue
		}
		if e1 == nil {
			ga, _ := stdjson.Marshal(a)
			gb, _ := stdjson.Marshal(b)
			if !bytes.Equal(ga, gb) {
				t.Errorf("%s: %s vs %s", in, ga, gb)
			}
			continue
		}
		var u1, u2 *UnmarshalTypeError
		var s1 *SyntaxError
		var s2 *stdjson.SyntaxError
		var ut2 *stdjson.UnmarshalTypeError
		switch {
		case errors.As(e2, &ut2):
			if !errors.As(e1, &u1) {
				t.Errorf("%s: want UnmarshalTypeError, got %T %v", in, e1, e1)
				continue
			}
			u2 = (*UnmarshalTypeError)(nil)
			if u1.Value != ut2.Value || u1.Type != ut2.Type || u1.Field != ut2.Field || u1.Struct != ut2.Struct {
				t.Errorf("%s: fields got {%q %v %q %q} want {%q %v %q %q}", in, u1.Value, u1.Type, u1.Struct, u1.Field, ut2.Value, ut2.Type, ut2.Struct, ut2.Field)
			}
			if e1.Error() != e2.Error() {
				t.Errorf("%s: message\n got  %s\n want %s", in, e1, e2)
			}
			_ = u2
		case errors.As(e2, &s2):
			if !errors.As(e1, &s1) {
				t.Errorf("%s: want SyntaxError, got %T %v", in, e1, e1)
			} else if s1.Offset != s2.Offset {
				t.Errorf("%s: syntax offset got %d want %d (%v / %v)", in, s1.Offset, s2.Offset, e1, e2)
			}
		}
	}
	for _, dst := range []any{nil, 5, tgt{}, (*tgt)(nil), new(int) == nil} {
		e1, e2 := Unmarshal([]byte(`{}`), dst), stdjson.Unmarshal([]byte(`{}`), dst)
		if typeName(e1) != typeName(e2) || (e1 != nil && e1.Error() != e2.Error()) {
			t.Errorf("dst %T: got %T %v want %T %v", dst, e1, e1, e2, e2)
		}
	}
}

func TestParityUnmarshalSemantics(t *testing.T) {
	type tgt struct {
		pBase
		FooBar int
		Baz    string `json:"bAz"`
		TK     map[pTextKey]int
		TM     pTextM
		TMP    *pTextM
		U      pUnm
		UP     *pUnm
		Any    any
		IP     *any
		Bytes  []byte
		MB     pMyBytes
		Arr    [3]int
		Str    pStrOpt
		Ifc    pIface
		PP     **int
		F32    float32
		T      time.Time
		D      time.Duration
		Ip     net.IP
		BI     *big.Int
		Sl     []int
		Emb    struct {
			Deep struct{ V []map[string][]int }
		}
	}
	inputs := []string{
		`{"id":1,"name":"n"}`, `{"ID":2,"NAME":"x"}`, `{"foobar":1,"FOOBAR":2,"BAZ":"z","baz":"y"}`, `{"TK":{"a|b":1}}`, `{"TK":{"ab":1}}`,
		`{"TM":"hello","TMP":"hi"}`, `{"TM":"bad"}`, `{"TM":5}`, `{"TM":null}`, `{"U":{"a":[1, 2]},"UP":null}`, `{"U":null}`, `{"UP":5}`,
		`{"Any":{"a":[1,{"b":null}]},"IP":3}`, `{"Bytes":"aGk=","MB":"aGk="}`, `{"Bytes":[1,2]}`, `{"Bytes":"!!"}`, `{"Arr":[1,2,3,4]}`, `{"Arr":[1]}`,
		`{"Str":{"i":"5","u":"6","f":"1.5","b":"true","s":"\"q\"","p":"7","sl":[1]}}`, `{"Str":{"i":"x"}}`, `{"Str":{"s":"q"}}`, `{"Str":{"i":""}}`,
		`{"Ifc":null}`, `{"Ifc":{}}`, `{"PP":5}`, `{"PP":null}`, `{"F32":3.4e38}`, `{"F32":3.5e38}`,
		`{"T":"2020-01-02T03:04:05.5+01:00"}`, `{"T":"nope"}`, `{"D":1000}`, `{"D":"1s"}`, `{"Ip":"1.2.3.4"}`, `{"BI":123456789012345678901234567890}`,
		`{"Sl":[1,2,3]}`, `{"Sl":[]}`, `{"Sl":null}`, `{"Emb":{"Deep":{"V":[{"a":[1,2]},{}]}}}`, `{"Emb":{"Deep":null}}`,
		` {"id" : 5 , "name":"\u00e9\ud83d\ude00\ud83d" } `, `{"name":"\/\b\f\n\r\t"}`, `{"name":"\u0000"}`, `{"name":"a\x"}`, `{"name":"\u12"}`,
		`{"id":1}{"id":2}`, `{"id":1} x`, `{"id":01}`, `{"id":-0}`, `{"id":1.0}`, `{"id":1E2}`, `{"id":"1"}`, `{"id":true}`,
		`{"Any":1e308}`, `{"Any":1.7976931348623157e309}`, `{"Any":-1e-400}`, `{"Any":123456789012345678}`, `{"Any":0.1}`,
		"{\"name\":\"\xff\"}", "{\"name\":\"\t\"}", `{"name":"x"`, `{"name"`, `{"name":`, `{`, `nul`, `[`, `{"a":}`,
		`{"FooBar":1,"foobar":2}`, `{"Emb":{"Deep":{"V":[null,{"a":null}]}}}`,
	}
	for _, in := range inputs {
		var a, b tgt
		e1, e2 := Unmarshal([]byte(in), &a), stdjson.Unmarshal([]byte(in), &b)
		if (e1 == nil) != (e2 == nil) {
			t.Errorf("%s: err got %v want %v", in, e1, e2)
			continue
		}
		if e1 != nil {
			continue
		}
		ga, _ := stdjson.Marshal(a)
		gb, _ := stdjson.Marshal(b)
		if !bytes.Equal(ga, gb) {
			t.Errorf("%s:\n got  %s\n want %s", in, ga, gb)
		}
	}
}

func TestParityUseNumberAndDisallow(t *testing.T) {
	for _, in := range []string{`{"a":1,"b":[1.5,"x",{"c":1e3}]}`, `123456789012345678901234567890`, `[1,2]`} {
		d1, d2 := NewDecoder(strings.NewReader(in)), stdjson.NewDecoder(strings.NewReader(in))
		d1.UseNumber()
		d2.UseNumber()
		var a, b any
		e1, e2 := d1.Decode(&a), d2.Decode(&b)
		if e1 != nil || e2 != nil {
			t.Fatalf("%s: %v %v", in, e1, e2)
		}
		x, _ := Marshal(a)
		y, _ := stdjson.Marshal(b)
		if !bytes.Equal(x, y) {
			t.Errorf("UseNumber %s: %s vs %s", in, x, y)
		}
		if reflect.TypeOf(a) != reflect.TypeOf(b) && reflect.TypeOf(a).String() != "json.Number" {
			t.Errorf("type %T vs %T", a, b)
		}
	}
	type s struct{ A int }
	for _, in := range []string{`{"A":1,"B":2}`, `{"A":1}`, `{"a":1,"x":{"y":1}}`} {
		d1, d2 := NewDecoder(strings.NewReader(in)), stdjson.NewDecoder(strings.NewReader(in))
		d1.DisallowUnknownFields()
		d2.DisallowUnknownFields()
		var a, b s
		if (d1.Decode(&a) == nil) != (d2.Decode(&b) == nil) {
			t.Errorf("DisallowUnknownFields %s differs", in)
		}
	}
}

func TestParityStreamDecoder(t *testing.T) {
	in := ` {"a":1} [1,2,3] "s" 4 null true {"b":[{"c":null}]} `
	d1, d2 := NewDecoder(strings.NewReader(in)), stdjson.NewDecoder(strings.NewReader(in))
	for i := 0; ; i++ {
		var a, b any
		e1, e2 := d1.Decode(&a), d2.Decode(&b)
		if (e1 == nil) != (e2 == nil) || (e1 == io.EOF) != (e2 == io.EOF) {
			t.Fatalf("#%d: %v vs %v", i, e1, e2)
		}
		if e1 != nil {
			break
		}
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("#%d: %#v vs %#v", i, a, b)
		}
		if d1.InputOffset() != d2.InputOffset() {
			t.Errorf("#%d offset %d vs %d", i, d1.InputOffset(), d2.InputOffset())
		}
	}
	tin := `{"a":[1,"x",null,true,{"b":2.5}],"c":{}} [] `
	t1, t2 := NewDecoder(strings.NewReader(tin)), stdjson.NewDecoder(strings.NewReader(tin))
	for i := 0; i < 40; i++ {
		k1, e1 := t1.Token()
		k2, e2 := t2.Token()
		if (e1 == nil) != (e2 == nil) {
			t.Fatalf("token #%d: %v vs %v", i, e1, e2)
		}
		if e1 != nil {
			break
		}
		if !reflect.DeepEqual(normTok(k1), normTok(k2)) {
			t.Fatalf("token #%d: %#v vs %#v", i, k1, k2)
		}
		if t1.More() != t2.More() {
			t.Fatalf("More() #%d differs", i)
		}
	}
	// Buffered reads rest of stream
	d3 := NewDecoder(strings.NewReader(`{"a":1} trailing`))
	var v any
	_ = d3.Decode(&v)
	rest, _ := io.ReadAll(d3.Buffered())
	if string(rest) != " trailing" {
		t.Errorf("Buffered = %q", rest)
	}
	// a huge single value split across small reads
	big := `{"k":"` + strings.Repeat("x", 100000) + `","l":[` + strings.Repeat("1,", 5000) + `1]}`
	var m map[string]any
	if err := NewDecoder(&oneByteReader{r: strings.NewReader(big)}).Decode(&m); err != nil || len(m["k"].(string)) != 100000 {
		t.Errorf("one-byte reader: %v", err)
	}
	// error mid-stream
	d4 := NewDecoder(strings.NewReader(`{"a":1} {bad} {"b":2}`))
	var x any
	if err := d4.Decode(&x); err != nil {
		t.Fatal(err)
	}
	if err := d4.Decode(&x); err == nil {
		t.Error("expected syntax error in stream")
	}
	// truncated
	if err := NewDecoder(strings.NewReader(`{"a":`)).Decode(&x); err != io.ErrUnexpectedEOF {
		t.Errorf("truncated: %v", err)
	}
}

type oneByteReader struct{ r io.Reader }

func (o *oneByteReader) Read(p []byte) (int, error) { return o.r.Read(p[:min(1, len(p))]) }

func normTok(t Token) any {
	if d, ok := t.(Delim); ok {
		return string(rune(d))
	}
	if d, ok := t.(stdjson.Delim); ok {
		return string(rune(d))
	}
	return t
}

func TestParityEncoderOptions(t *testing.T) {
	v := map[string]any{"a": "<b>&", "z": []int{1, 2}, "e": map[string]any{}, "n": nil, "s": []any{}}
	for _, html := range []bool{true, false} {
		for _, ind := range [][2]string{{"", ""}, {"", "  "}, {">", "\t"}} {
			var b1, b2 bytes.Buffer
			e1, e2 := NewEncoder(&b1), stdjson.NewEncoder(&b2)
			e1.SetEscapeHTML(html)
			e2.SetEscapeHTML(html)
			if ind[0] != "" || ind[1] != "" {
				e1.SetIndent(ind[0], ind[1])
				e2.SetIndent(ind[0], ind[1])
			}
			for i := 0; i < 2; i++ {
				_ = e1.Encode(v)
				_ = e2.Encode(v)
			}
			if b1.String() != b2.String() {
				t.Errorf("html=%v indent=%q:\n got  %q\n want %q", html, ind, b1.String(), b2.String())
			}
		}
	}
}

func TestParityHelpers(t *testing.T) {
	for _, in := range []string{`{"a":[1,2,{"b":"<x>\u2028"}],"c":{}, "d":[ ]}`, "  [1 , 2]\n", `"\u003c"`, `{}`, `[]`, `[{}]`, `{"a":[]}`, `[[],[[]]]`} {
		for _, pfx := range []string{"", ">>"} {
			var b1, b2 bytes.Buffer
			e1, e2 := Indent(&b1, []byte(in), pfx, "  "), stdjson.Indent(&b2, []byte(in), pfx, "  ")
			if (e1 == nil) != (e2 == nil) || b1.String() != b2.String() {
				t.Errorf("Indent(%q,%q):\n got  %q (%v)\n want %q (%v)", in, pfx, b1.String(), e1, b2.String(), e2)
			}
		}
		var b1, b2 bytes.Buffer
		_ = Compact(&b1, []byte(in))
		_ = stdjson.Compact(&b2, []byte(in))
		if b1.String() != b2.String() {
			t.Errorf("Compact(%q): %q vs %q", in, b1.String(), b2.String())
		}
		b1.Reset()
		b2.Reset()
		HTMLEscape(&b1, []byte(in))
		stdjson.HTMLEscape(&b2, []byte(in))
		if b1.String() != b2.String() {
			t.Errorf("HTMLEscape(%q): %q vs %q", in, b1.String(), b2.String())
		}
	}
}

func TestParityNumberType(t *testing.T) {
	for _, s := range []string{"1", "-1.5", "1e3", "abc", "", "9223372036854775808", "1.5"} {
		n1, n2 := Number(s), stdjson.Number(s)
		i1, e1 := n1.Int64()
		i2, e2 := n2.Int64()
		f1, e3 := n1.Float64()
		f2, e4 := n2.Float64()
		if i1 != i2 || (e1 == nil) != (e2 == nil) || f1 != f2 || (e3 == nil) != (e4 == nil) || n1.String() != n2.String() {
			t.Errorf("Number(%q) differs", s)
		}
	}
	// interop with encoding/json.Number inside our structs
	got, err := Marshal(struct{ N stdjson.Number }{"12.5"})
	if err != nil || string(got) != `{"N":12.5}` {
		t.Errorf("stdjson.Number marshal: %s %v", got, err)
	}
	var v struct{ N stdjson.Number }
	if err := Unmarshal([]byte(`{"N":12.50}`), &v); err != nil || v.N != "12.50" {
		t.Errorf("stdjson.Number unmarshal: %v %v", v, err)
	}
	var a any
	if err := Unmarshal([]byte(`12`), &a); err != nil || a != float64(12) {
		t.Errorf("any number: %v %v", a, err)
	}
}

func TestParityErrorTypes(t *testing.T) {
	_ = &UnsupportedTypeError{}
	_ = &InvalidUTF8Error{}
	_ = &UnmarshalFieldError{}
	_ = &UnsupportedValueError{}
	_, err := Marshal(make(chan int))
	var ute *UnsupportedTypeError
	if !errors.As(err, &ute) || ute.Type.Kind() != reflect.Chan {
		t.Errorf("chan error %T %v", err, err)
	}
	_, err = Marshal(math.NaN())
	var uve *UnsupportedValueError
	if !errors.As(err, &uve) {
		t.Errorf("NaN error %T %v", err, err)
	}
	_, err = Marshal(pErrMarsh{})
	var me *MarshalerError
	if !errors.As(err, &me) {
		t.Errorf("marshaler error %T %v", err, err)
	}
	var tgt int
	err = Unmarshal([]byte(`{}`), tgt)
	var iue *InvalidUnmarshalError
	if !errors.As(err, &iue) {
		t.Errorf("invalid unmarshal %T %v", err, err)
	}
}

func typeName(v any) string {
	s := reflect.TypeOf(v).String()
	if i := strings.LastIndex(s, "."); i >= 0 {
		return s[i+1:]
	}
	return s
}
