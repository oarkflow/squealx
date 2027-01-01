package json

import (
	"bytes"
	stdjson "encoding/json"
	"testing"
)

// stdIsV2 reports whether encoding/json in this toolchain is backed by the
// v2 engine (Go 1.27 default), whose error wording, invalid-UTF-8 output and
// error context differ from the v1 behavior this package reproduces.
var stdIsV2 = func() bool {
	b, _ := stdjson.Marshal("\xff")
	return !bytes.Contains(b, []byte(`\ufffd`))
}()

// requireStdV1 skips tests that compare exact encoding/json v1 behavior when
// the linked encoding/json is v2. Run them with GOEXPERIMENT=nojsonv2.
func requireStdV1(t testing.TB) {
	t.Helper()
	if stdIsV2 {
		t.Skip("exact parity with encoding/json v1 needs GOEXPERIMENT=nojsonv2 on this toolchain")
	}
}
