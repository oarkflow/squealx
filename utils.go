package squealx

import (
	"database/sql"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"unicode"
	"unicode/utf8"

	"github.com/oarkflow/jet"
)

// Contains appends '%' on both sides of the input string
func Contains(val string) string {
	return "%" + val + "%"
}

// StartsWith appends '%' on the right side of the input string
func StartsWith(val string) string {
	return val + "%"
}

// EndsWith appends '%' on the left side of the input string
func EndsWith(val string) string {
	return "%" + val
}

// Sum appends '%' on the left side of the input string
func Sum(val string) string {
	return fmt.Sprintf("SUM(%s)", val)
}

func IsNamedQuery(query string) bool {
	if !mayContainNamedParam(query) {
		return false
	}
	_, names, err := compileNamedQueryCached(query, QUESTION)
	return err == nil && len(names) > 0
}

// LimitQuery appends or replaces an outer "LIMIT 1" clause, preserving any
// OFFSET and trailing locking clause (FOR UPDATE). Use LimitQueryForDriver
// when the target may be SQL Server or Oracle.
func LimitQuery(query string) string {
	return LimitQueryForDriver("", query)
}

// ReplacePlaceholders rewrites @name placeholders to :name named parameters.
// It does not rewrite inside string literals (including E” strings),
// quoted identifiers, comments or dollar-quoted bodies, and it preserves
// MySQL user/system variables: assignments (@var := 1, SET @var = 1) and
// @@global/@@session variables, as well as operators such as @> and <@.
func ReplacePlaceholders(query string) string {
	if !strings.Contains(query, "@") {
		return query
	}
	var result strings.Builder
	result.Grow(len(query))

	for i := 0; i < len(query); {
		if end, ok := skipSQLText(query, i); ok {
			result.WriteString(query[i:end])
			i = end
			continue
		}
		if query[i] != '@' {
			result.WriteByte(query[i])
			i++
			continue
		}
		// @@global.var / @@session.var / @@var: system variable, verbatim.
		if i+1 < len(query) && query[i+1] == '@' {
			end := i + 2
			end = scanAtName(query, end)
			// Optional dotted qualifier (@@session.sql_mode).
			for end+1 < len(query) && query[end] == '.' && isAtNameStart(query, end+1) {
				end = scanAtName(query, end+1)
			}
			result.WriteString(query[i:end])
			i = end
			continue
		}
		if !isAtNameStart(query, i+1) {
			// Operator (@>, <@, @?, @-@) or a lone @.
			result.WriteByte(query[i])
			i++
			continue
		}
		end := scanAtName(query, i+1)
		// Dotted segments belong to the placeholder (@a.b -> :a.b) only
		// when a name follows the dot; a trailing dot stays punctuation.
		nameEnd := end
		for nameEnd+1 < len(query) && query[nameEnd] == '.' && isAtNameStart(query, nameEnd+1) {
			nameEnd = scanAtName(query, nameEnd+1)
		}
		if isAtAssignment(query, i, nameEnd) {
			result.WriteString(query[i:nameEnd])
			i = nameEnd
			continue
		}
		result.WriteByte(':')
		result.WriteString(query[i+1 : nameEnd])
		i = nameEnd
	}
	return result.String()
}

func isAtNameStart(s string, i int) bool {
	if i >= len(s) {
		return false
	}
	c := s[i]
	if c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
		return true
	}
	if c >= utf8.RuneSelf {
		r, _ := utf8.DecodeRuneInString(s[i:])
		return unicode.IsLetter(r)
	}
	return false
}

// scanAtName returns the offset just past the identifier starting at i.
func scanAtName(s string, i int) int {
	for i < len(s) {
		c := s[i]
		if c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			i++
			continue
		}
		if c >= utf8.RuneSelf {
			r, w := utf8.DecodeRuneInString(s[i:])
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				i += w
				continue
			}
		}
		break
	}
	return i
}

// isAtAssignment reports whether the @name at [at, nameEnd) is a MySQL user
// variable assignment rather than a placeholder: @var := expr anywhere, or
// @var = expr in a SET list (SET @var = 1, @other = 2).
func isAtAssignment(query string, at, nameEnd int) bool {
	j := nameEnd
	for j < len(query) && (query[j] == ' ' || query[j] == '\t') {
		j++
	}
	if j+1 < len(query) && query[j] == ':' && query[j+1] == '=' {
		return true
	}
	if j >= len(query) || query[j] != '=' || (j+1 < len(query) && query[j+1] == '=') {
		return false
	}
	// Look backwards for SET at the start of this assignment list:
	// SET @a = 1, @b = 2 — walk over earlier list items.
	k := at
	for {
		k--
		for k >= 0 && (query[k] == ' ' || query[k] == '\t' || query[k] == '\r' || query[k] == '\n') {
			k--
		}
		if k < 0 {
			return false
		}
		if query[k] == ',' {
			// Previous list item: skip back over "@name = value" crudely by
			// searching for the previous '@' or SET before this comma.
			seg := query[:k]
			if idx := strings.LastIndex(seg, "@"); idx >= 0 {
				k = idx
				continue
			}
			k--
			continue
		}
		end := k + 1
		for k >= 0 && isSQLWordByte(query[k]) {
			k--
		}
		return strings.EqualFold(query[k+1:end], "SET")
	}
}

// templateRenderingEnabled gates Jet template rendering in SanitizeQuery.
var templateRenderingEnabled atomic.Bool

// EnableTemplateRendering opts in to Jet template rendering ({{ ... }}) in
// SanitizeQuery for the whole process. It is safe to call concurrently with
// query execution.
//
// BREAKING CHANGE (v0.1.0): template rendering used to happen automatically
// for every query containing "{{" with arguments, interpolating argument
// values directly into SQL text. It is now OFF by default: such queries pass
// through literally. Enable it here, per call with SanitizeQueryWithOptions /
// WithTemplateRendering, or render explicitly with RenderTemplateQuery.
// Only ever render templates you control, with values you trust: rendering
// splices values into SQL and bypasses parameter binding.
func EnableTemplateRendering(enabled bool) {
	templateRenderingEnabled.Store(enabled)
}

// TemplateRenderingEnabled reports the process-wide template opt-in.
func TemplateRenderingEnabled() bool {
	return templateRenderingEnabled.Load()
}

// SanitizeOptions controls SanitizeQueryWithOptions.
type SanitizeOptions struct {
	// TemplateRendering renders {{ ... }} Jet templates using the first
	// argument. When nil, the process-wide EnableTemplateRendering setting
	// applies.
	TemplateRendering *bool
}

// SanitizeOption configures SanitizeQueryWithOptions.
type SanitizeOption func(*SanitizeOptions)

// WithTemplateRendering explicitly enables or disables Jet template
// rendering for one SanitizeQueryWithOptions call, overriding the
// process-wide setting.
func WithTemplateRendering(enabled bool) SanitizeOption {
	return func(o *SanitizeOptions) { o.TemplateRendering = &enabled }
}

// RenderTemplateQuery renders a Jet template query ({{ ... }}) against arg,
// interpolating values into the SQL text. This is the explicit per-call
// opt-in; it does not consult EnableTemplateRendering. Only render templates
// you control with values you trust — prefer named/positional parameters for
// anything user-supplied. The @name placeholder rewrite and SafeQuery checks
// are applied as in SanitizeQuery.
func RenderTemplateQuery(query string, arg any) (string, error) {
	return renderTemplateQuery(query, arg, []any{arg})
}

func renderTemplateQuery(query string, arg any, allArgs []any) (string, error) {
	if strings.Contains(query, "@") {
		query = ReplacePlaceholders(query)
	}
	parser := jet.NewWithMemory(jet.WithDelims("{{", "}}"))
	q, err := parser.ParseTemplate(query, arg)
	if err != nil {
		return "", fmt.Errorf("squealx: render SQL template: %w", err)
	}
	if err := SafeQuery(q, allArgs...); err != nil {
		return "", err
	}
	return q, nil
}

// SanitizeQuery applies the @name placeholder rewrite and SafeQuery checks.
// Jet templates are rendered only when opted in (see EnableTemplateRendering);
// by default a query containing "{{" passes through literally.
func SanitizeQuery(query string, args ...any) (string, error) {
	return sanitizeQuery(query, nil, args)
}

// SanitizeQueryWithOptions is SanitizeQuery with per-call options, e.g.
// SanitizeQueryWithOptions(q, []SanitizeOption{WithTemplateRendering(true)}, arg).
func SanitizeQueryWithOptions(query string, options []SanitizeOption, args ...any) (string, error) {
	var opts SanitizeOptions
	for _, option := range options {
		if option != nil {
			option(&opts)
		}
	}
	return sanitizeQuery(query, opts.TemplateRendering, args)
}

func sanitizeQuery(query string, templateOverride *bool, args []any) (string, error) {
	if strings.Contains(query, "@") {
		query = ReplacePlaceholders(query)
	}
	render := templateRenderingEnabled.Load()
	if templateOverride != nil {
		render = *templateOverride
	}
	if !render || !strings.Contains(query, "{{") || len(args) == 0 {
		if err := SafeQuery(query, args...); err != nil {
			return "", err
		}
		return query, nil
	}
	return renderTemplateQuery(query, args[0], args)
}

func printStack() {
	const depth = 10
	callers := make([]uintptr, depth)
	n := runtime.Callers(2, callers)
	for i := 0; i < n; i++ {
		pc := callers[i]
		fn := runtime.FuncForPC(pc)
		if fn == nil {
			continue
		}
		file, line := fn.FileLine(pc)
		fmt.Printf("%s:%d - %s\n", file, line, fn.Name())
	}
}

func CanError(err error, errIfNotFound bool) error {
	if err == nil {
		return nil
	}
	if err != sql.ErrNoRows {
		return err
	}
	if errIfNotFound {
		return err
	}
	return nil
}
