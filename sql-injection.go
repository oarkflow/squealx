package squealx

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"sync/atomic"
)

// Each pattern is wrapped in its own capturing group.
var combinedPatterns = []string{
	`(\b(?:or|and)\b\s+\d+\s*=\s*\d+)`, // boolean_tautology
	`(union\b\s+select)`,               // union_select
	// sql_comment: -- or a MySQL # comment. The PostgreSQL JSON operators
	// #>, #>> and #- are not comments and must not match.
	`((?:--|#(?:[^>\-=]|$)))`,
	`(;.*\b(?:select|update|insert|delete|drop|create|alter|truncate)\b)`, // piggyback_query
	`(\b(?:or|and)\b\s+1\s*=\s*1)`,                                        // always_true
	`(\b(?:drop|alter|create|truncate)\b)`,                                // sql_command
	`(/\*.*?\*/)`,                                                         // inline_comment
	`(\b(?:exec|execute)\b)`,                                              // exec_command
	`(\bsleep\s*\()`,                                                      // sleep_function
	`(\bbenchmark\s*\()`,                                                  // benchmark_function
	`(\bload_file\s*\()`,                                                  // load_file
	`(\binto\s+outfile\b)`,                                                // into_outfile
	`(0x[0-9a-fA-F]+)`,                                                    // hex_encoding
	`(\b(?:concat|char)\s*\()`,                                            // concat_function
	`(/\*.*(?:--|#).*?\*/)`,                                               // obfuscated_comment
}

// patternNames holds the names corresponding to each combined pattern.
var patternNames = []string{
	"boolean_tautology",
	"union_select",
	"sql_comment",
	"piggyback_query",
	"always_true",
	"sql_command",
	"inline_comment",
	"exec_command",
	"sleep_function",
	"benchmark_function",
	"load_file",
	"into_outfile",
	"hex_encoding",
	"concat_function",
	"obfuscated_comment",
}

// errorMessages provides a unique error message for each detected pattern.
var errorMessages = map[string]string{
	"boolean_tautology":  "Detected boolean tautology injection attempt.",
	"union_select":       "Detected UNION SELECT injection attempt.",
	"sql_comment":        "Detected SQL comment injection attempt.",
	"piggyback_query":    "Detected piggyback query injection attempt.",
	"always_true":        "Detected always-true injection attempt.",
	"sql_command":        "Detected dangerous SQL command injection attempt.",
	"inline_comment":     "Detected inline comment injection attempt.",
	"exec_command":       "Detected execution command injection attempt.",
	"sleep_function":     "Detected sleep function injection attempt.",
	"benchmark_function": "Detected benchmark function injection attempt.",
	"load_file":          "Detected load_file function injection attempt.",
	"into_outfile":       "Detected INTO OUTFILE injection attempt.",
	"hex_encoding":       "Detected hex encoding injection attempt.",
	"concat_function":    "Detected concat or char function injection attempt.",
	"obfuscated_comment": "Detected obfuscated comment injection attempt.",
}

// combinedInjectionRegex is built by joining all patterns using alternation.
var combinedInjectionRegex = regexp.MustCompile("(?i)" + strings.Join(combinedPatterns, "|"))

// safeQueryEnabled is the race-safe switch behind SetSafeQueryEnabled.
var safeQueryEnabled atomic.Bool

// EnableSafeQuery is the legacy switch for SafeQuery checks.
//
// Deprecated: assign through SetSafeQueryEnabled instead. Direct assignment
// to this variable is not race-safe while queries are running; it is still
// honoured (read on each check) so existing programs that set it once at
// startup keep working.
var EnableSafeQuery bool

// SetSafeQueryEnabled turns the SafeQuery tripwire on or off. It is safe to
// call concurrently with query execution.
func SetSafeQueryEnabled(enabled bool) {
	safeQueryEnabled.Store(enabled)
}

// SafeQueryEnabled reports whether SafeQuery checks are active, via either
// SetSafeQueryEnabled or the legacy EnableSafeQuery variable.
func SafeQueryEnabled() bool {
	return safeQueryEnabled.Load() || EnableSafeQuery
}

func detectInjectionCombinedWithGroups(input string) []string {
	var detectedErrors []string
	s := strings.ToLower(strings.TrimSpace(input))
	match := combinedInjectionRegex.FindStringSubmatch(s)
	if match != nil {
		for i, group := range match[1:] {
			if group != "" {
				patternName := patternNames[i]
				if errMsg, ok := errorMessages[patternName]; ok {
					detectedErrors = append(detectedErrors, errMsg)
				} else {
					detectedErrors = append(detectedErrors, "Detected unknown injection pattern.")
				}
			}
		}
	}
	return detectedErrors
}

// SafeQuery is an opt-in, regex-based tripwire over the query text and the
// string values reachable from its arguments (including strings nested in
// maps, structs, slices, arrays and pointers, as named-query arguments are).
//
// It is disabled by default and is NOT a security boundary: bound parameters
// and least-privilege database credentials are the actual safeguards. The
// patterns have both false positives (valid DDL, hex literals, comments in
// data) and false negatives (anything the regexes do not describe). Enable
// it with SetSafeQueryEnabled(true) only as defence-in-depth logging/alerting
// that happens to reject, never as proof a query is safe.
//
// Argument values are never logged or included in the returned error.
func SafeQuery(query string, args ...any) error {
	if !SafeQueryEnabled() {
		return nil
	}
	// Pass a copy to the slow path so the disabled fast path above does not
	// force every caller's variadic slice onto the heap.
	return safeQuerySlow(query, append([]any(nil), args...))
}

func safeQuerySlow(query string, args []any) error {
	if !SafeQueryEnabled() {
		return nil
	}
	stripped := string(RemoveSQLComments([]byte(query)))
	if errors := detectInjectionCombinedWithGroups(stripped); len(errors) > 0 {
		return fmt.Errorf("unsafe query string detected: %s", strings.Join(errors, " "))
	}
	checker := &safeArgChecker{seen: make(map[visitKey]struct{})}
	for i, arg := range args {
		if err := checker.check(reflect.ValueOf(arg), 0); err != nil {
			return fmt.Errorf("unsafe query parameter %d detected: %w", i, err)
		}
	}
	return nil
}

type visitKey struct {
	typ reflect.Type
	ptr uintptr
}

// safeArgChecker walks argument values looking for suspicious strings. It
// is cycle-safe and bounded so a hostile or accidental huge structure cannot
// make the check itself a denial of service.
type safeArgChecker struct {
	seen  map[visitKey]struct{}
	nodes int
}

const (
	safeArgMaxDepth = 32
	safeArgMaxNodes = 10000
)

func (c *safeArgChecker) check(v reflect.Value, depth int) error {
	if !v.IsValid() || depth > safeArgMaxDepth {
		return nil
	}
	c.nodes++
	if c.nodes > safeArgMaxNodes {
		return nil
	}
	switch v.Kind() {
	case reflect.String:
		if errors := detectInjectionCombinedWithGroups(v.String()); len(errors) > 0 {
			return fmt.Errorf("%s", strings.Join(errors, " "))
		}
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		if v.Kind() == reflect.Pointer {
			key := visitKey{v.Type(), v.Pointer()}
			if _, ok := c.seen[key]; ok {
				return nil
			}
			c.seen[key] = struct{}{}
		}
		return c.check(v.Elem(), depth+1)
	case reflect.Map:
		if v.IsNil() {
			return nil
		}
		key := visitKey{v.Type(), v.Pointer()}
		if _, ok := c.seen[key]; ok {
			return nil
		}
		c.seen[key] = struct{}{}
		iter := v.MapRange()
		for iter.Next() {
			if err := c.check(iter.Key(), depth+1); err != nil {
				return err
			}
			if err := c.check(iter.Value(), depth+1); err != nil {
				return err
			}
		}
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice {
			if v.IsNil() {
				return nil
			}
			if v.Type().Elem().Kind() == reflect.Uint8 {
				if errors := detectInjectionCombinedWithGroups(string(v.Bytes())); len(errors) > 0 {
					return fmt.Errorf("%s", strings.Join(errors, " "))
				}
				return nil
			}
			if v.Len() > 0 {
				key := visitKey{v.Type(), v.Pointer()}
				if _, ok := c.seen[key]; ok {
					return nil
				}
				c.seen[key] = struct{}{}
			}
		}
		for i := 0; i < v.Len(); i++ {
			if err := c.check(v.Index(i), depth+1); err != nil {
				return err
			}
		}
	case reflect.Struct:
		t := v.Type()
		for i := 0; i < v.NumField(); i++ {
			if t.Field(i).PkgPath != "" {
				continue // unexported: cannot Interface, and not caller data
			}
			if err := c.check(v.Field(i), depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

// RemoveSQLComments removes SQL comments from the input byte slice, in place,
// returning the shortened slice. It handles -- and MySQL # line comments and
// /* ... */ block comments (which nest). The PostgreSQL JSON operators #>,
// #>> and #- are not comments and are preserved, so text after them is still
// checked by SafeQuery. String literals, quoted identifiers and dollar-quoted
// bodies are preserved intact so comment-like text inside them is not removed.
func RemoveSQLComments(src []byte) []byte {
	s := string(src)
	w := 0
	for i := 0; i < len(s); {
		// Preserve literals/identifiers/dollar-quoted bodies verbatim.
		switch s[i] {
		case '\'', '"', '`':
			end := skipQuoted(s, i, s[i])
			w += copy(src[w:], s[i:end])
			i = end
			continue
		case '[':
			if isBracketIdentifierStart(s, i) {
				end := skipBracketIdentifier(s, i)
				w += copy(src[w:], s[i:end])
				i = end
				continue
			}
		case '$':
			if end, ok := skipDollarQuote(s, i); ok {
				w += copy(src[w:], s[i:end])
				i = end
				continue
			}
		case '-':
			if i+1 < len(s) && s[i+1] == '-' {
				i = skipLineComment(s, i+2)
				if i > 0 && s[i-1] == '\n' {
					src[w] = '\n'
					w++
				}
				continue
			}
		case '#':
			if isHashComment(s, i) {
				i = skipLineComment(s, i+1)
				if i > 0 && s[i-1] == '\n' {
					src[w] = '\n'
					w++
				}
				continue
			}
		case '/':
			if i+1 < len(s) && s[i+1] == '*' {
				i = skipBlockComment(s, i+2)
				src[w] = ' '
				w++
				continue
			}
		}
		src[w] = s[i]
		w++
		i++
	}
	return src[:w]
}
