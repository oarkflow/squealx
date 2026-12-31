package squealx

import "strings"

// This file holds the shared lexical scanner used by the named-parameter
// compiler, Rebind/In, the @placeholder rewrite and the LIMIT/RETURNING
// clause helpers. It is deliberately dialect-tolerant rather than
// dialect-exact: string literals (including E'' escapes), quoted
// identifiers ("...", `...`, [...]), line/block comments (block comments
// nest, as in PostgreSQL), MySQL # comments and PostgreSQL dollar-quoted
// bodies are all skipped so their contents are never mistaken for bind
// markers or clause keywords.

// isSQLWordByte reports whether b can appear inside an unquoted identifier.
func isSQLWordByte(b byte) bool {
	return b == '_' || b == '$' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= 0x80
}

func isIdentStartByte(b byte) bool {
	return b == '_' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= 0x80
}

// skipQuoted returns the offset just past a quoted string/identifier that
// starts at start (s[start] is the quote). Doubled quotes are escapes, and
// inside single-quoted strings a backslash escapes the next byte, which
// covers both MySQL strings and PostgreSQL E” strings (E'it\'s', E'\\').
// An unterminated quote consumes the rest of the input.
func skipQuoted(s string, start int, quote byte) int {
	for i := start + 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			if quote == '\'' && i+1 < len(s) {
				i++
			}
		case quote:
			if i+1 < len(s) && s[i+1] == quote {
				i++
				continue
			}
			return i + 1
		}
	}
	return len(s)
}

// skipBracketIdentifier returns the offset just past a [...] identifier.
// ]] is an escaped ]. Unterminated input consumes the rest.
func skipBracketIdentifier(s string, start int) int {
	for i := start + 1; i < len(s); i++ {
		if s[i] == ']' {
			if i+1 < len(s) && s[i+1] == ']' {
				i++
				continue
			}
			return i + 1
		}
	}
	return len(s)
}

// isBracketIdentifierStart reports whether the '[' at i plausibly opens a
// quoted identifier ([col], [my col], [#temp]) rather than an array
// subscript or slice (arr[1], arr[:2], arr[:idx]), whose contents may
// legitimately contain bind markers.
func isBracketIdentifierStart(s string, i int) bool {
	if i+1 >= len(s) {
		return false
	}
	c := s[i+1]
	return isIdentStartByte(c) || c == '#' || c == '@'
}

func skipLineComment(s string, start int) int {
	if j := strings.IndexByte(s[start:], '\n'); j >= 0 {
		return start + j + 1
	}
	return len(s)
}

// skipBlockComment returns the offset just past a /* ... */ comment whose
// body starts at start (just after the opening /*). Block comments nest,
// matching PostgreSQL; an unterminated comment consumes the rest.
func skipBlockComment(s string, start int) int {
	depth := 1
	for i := start; i+1 < len(s); i++ {
		switch {
		case s[i] == '/' && s[i+1] == '*':
			depth++
			i++
		case s[i] == '*' && s[i+1] == '/':
			depth--
			i++
			if depth == 0 {
				return i + 1
			}
		}
	}
	return len(s)
}

// skipDollarQuote returns the offset just past a PostgreSQL dollar-quoted
// string ($$...$$ or $tag$...$tag$) starting at start. The tag follows
// unquoted-identifier rules (it may not start with a digit, so $1 positional
// parameters are not dollar quotes). ok is false when start does not open a
// dollar quote; an unterminated dollar quote consumes the rest.
func skipDollarQuote(s string, start int) (int, bool) {
	endTag := start + 1
	if endTag < len(s) && s[endTag] != '$' {
		if !isIdentStartByte(s[endTag]) {
			return start, false
		}
		for endTag < len(s) && (isIdentStartByte(s[endTag]) || s[endTag] >= '0' && s[endTag] <= '9') {
			endTag++
		}
	}
	if endTag >= len(s) || s[endTag] != '$' {
		return start, false
	}
	tag := s[start : endTag+1]
	if j := strings.Index(s[endTag+1:], tag); j >= 0 {
		return endTag + 1 + j + len(tag), true
	}
	return len(s), true
}

// isHashComment reports whether the '#' at i starts a MySQL line comment.
// The PostgreSQL JSON operators #>, #>> and #- (and #=) are operators, not
// comments, and must never hide the rest of the line.
func isHashComment(s string, i int) bool {
	if i >= len(s) || s[i] != '#' {
		return false
	}
	if i+1 < len(s) {
		switch s[i+1] {
		case '>', '-', '=':
			return false
		}
	}
	return true
}

// skipSQLText returns the offset just past the string literal, quoted
// identifier, comment or dollar-quoted body starting at i, or ok=false when
// s[i] starts none of those.
func skipSQLText(s string, i int) (int, bool) {
	switch s[i] {
	case '\'', '"', '`':
		return skipQuoted(s, i, s[i]), true
	case '[':
		if isBracketIdentifierStart(s, i) {
			return skipBracketIdentifier(s, i), true
		}
	case '-':
		if i+1 < len(s) && s[i+1] == '-' {
			return skipLineComment(s, i+2), true
		}
	case '#':
		if isHashComment(s, i) {
			return skipLineComment(s, i+1), true
		}
	case '/':
		if i+1 < len(s) && s[i+1] == '*' {
			return skipBlockComment(s, i+2), true
		}
	case '$':
		if end, ok := skipDollarQuote(s, i); ok {
			return end, true
		}
	}
	return i, false
}

// matchingParen returns the offset of the ')' matching the '(' at open,
// ignoring parentheses inside literals, identifiers and comments, or -1.
func matchingParen(s string, open int) int {
	depth := 0
	for i := open; i < len(s); {
		if end, ok := skipSQLText(s, i); ok {
			i = end
			continue
		}
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
		i++
	}
	return -1
}

func hasKeywordAt(query string, i int, upperKeyword string) bool {
	if i+len(upperKeyword) > len(query) || !strings.EqualFold(query[i:i+len(upperKeyword)], upperKeyword) {
		return false
	}
	if i > 0 && isSQLWordByte(query[i-1]) {
		return false
	}
	end := i + len(upperKeyword)
	return end == len(query) || !isSQLWordByte(query[end])
}

// nextSQLWord returns the upper-cased word starting at or after i (skipping
// whitespace and comments) and the offset just past it.
func nextSQLWord(s string, i int) (string, int) {
	for i < len(s) {
		if s[i] == ' ' || s[i] == '\t' || s[i] == '\r' || s[i] == '\n' {
			i++
			continue
		}
		if end, ok := skipSQLText(s, i); ok && (s[i] == '-' || s[i] == '/' || s[i] == '#') {
			i = end
			continue
		}
		break
	}
	start := i
	for i < len(s) && isSQLWordByte(s[i]) {
		i++
	}
	if start == i {
		return "", i
	}
	return strings.ToUpper(s[start:i]), i
}

// topLevelKeyword returns the byte offset of the last top-level occurrence of
// keyword. It ignores quoted strings, quoted identifiers, comments,
// PostgreSQL dollar-quoted bodies, and nested parenthesized expressions.
func topLevelKeyword(query, keyword string) int {
	return topLevelKeywords(query, keyword)[strings.ToUpper(keyword)]
}

// topLevelKeywords is topLevelKeyword for several keywords in one scan; the
// result maps each upper-cased keyword to its last top-level offset, or -1.
func topLevelKeywords(query string, keywords ...string) map[string]int {
	found := make(map[string]int, len(keywords))
	upper := make([]string, len(keywords))
	for i, kw := range keywords {
		upper[i] = strings.ToUpper(kw)
		found[upper[i]] = -1
	}
	depth := 0
	for i := 0; i < len(query); {
		if end, ok := skipSQLText(query, i); ok {
			i = end
			continue
		}
		switch query[i] {
		case '(':
			depth++
			i++
			continue
		case ')':
			if depth > 0 {
				depth--
			}
			i++
			continue
		}
		if depth == 0 && isIdentStartByte(query[i]) {
			matched := false
			for _, kw := range upper {
				if hasKeywordAt(query, i, kw) {
					found[kw] = i
					i += len(kw)
					matched = true
					break
				}
			}
			if matched {
				continue
			}
		}
		i++
	}
	return found
}

// lockingClauseStart returns the offset of a top-level locking clause
// (FOR UPDATE/SHARE/NO KEY UPDATE/KEY SHARE, LOCK IN SHARE MODE), or -1.
// LIMIT/OFFSET/FETCH must be emitted before it.
func lockingClauseStart(query string) int {
	found := topLevelKeywords(query, "FOR", "LOCK")
	best := -1
	if idx := found["FOR"]; idx >= 0 {
		if word, _ := nextSQLWord(query, idx+len("FOR")); word == "UPDATE" || word == "SHARE" || word == "NO" || word == "KEY" {
			best = idx
		}
	}
	if idx := found["LOCK"]; idx >= 0 && (best < 0 || idx < best) {
		if word, _ := nextSQLWord(query, idx+len("LOCK")); word == "IN" {
			best = idx
		}
	}
	return best
}

func trimSQLTerminator(query string) string {
	query = strings.TrimSpace(query)
	for strings.HasSuffix(query, ";") {
		query = strings.TrimSpace(strings.TrimSuffix(query, ";"))
	}
	return query
}

// clauseHasPlaceholder reports whether a LIMIT/FETCH clause body contains a
// bind marker. Replacing such a clause with a literal would silently drop
// an argument, so callers leave those queries unchanged instead.
func clauseHasPlaceholder(body string) bool {
	for i := 0; i < len(body); i++ {
		switch body[i] {
		case '?', '$', '@':
			return true
		case ':':
			if i+1 < len(body) && isIdentStartByte(body[i+1]) {
				return true
			}
		}
	}
	return false
}

// LimitQueryForDriver constrains a query to one row using the target driver's
// syntax. It is intentionally lexical rather than regex-based, so LIMIT text in
// strings, comments, CTEs, and subqueries is not mistaken for the outer clause.
//
// An existing OFFSET is preserved (LIMIT 1 OFFSET n), a locking clause stays
// last (LIMIT 1 ... FOR UPDATE), and a MySQL LIMIT offset,count keeps its
// offset. A LIMIT/FETCH clause containing a bind placeholder is left
// unchanged rather than dropping the argument.
func LimitQueryForDriver(driverName, query string) string {
	query = trimSQLTerminator(query)
	if query == "" {
		return query
	}
	switch strings.ToLower(driverName) {
	case "mssql", "sqlserver":
		return limitSQLServer(query)
	case "oracle", "godror", "oci8":
		return limitWithFetch(query, true)
	default:
		return limitWithFetch(query, false)
	}
}

// limitWithFetch implements LIMIT (or, for Oracle, FETCH FIRST) rewriting.
func limitWithFetch(query string, oracle bool) string {
	found := topLevelKeywords(query, "LIMIT", "OFFSET", "FETCH")
	limitAt, offsetAt, fetchAt := found["LIMIT"], found["OFFSET"], found["FETCH"]
	lockAt := lockingClauseStart(query)

	tailEnd := len(query)
	if lockAt >= 0 {
		tailEnd = lockAt
	}
	clauseEnd := func(start int) int {
		end := tailEnd
		for _, at := range []int{limitAt, offsetAt, fetchAt} {
			if at > start && at < end {
				end = at
			}
		}
		return end
	}

	if limitAt >= 0 && clauseHasPlaceholder(query[limitAt:clauseEnd(limitAt)]) {
		return query
	}
	if fetchAt >= 0 && clauseHasPlaceholder(query[fetchAt:clauseEnd(fetchAt)]) {
		return query
	}

	offsetClause := ""
	if offsetAt >= 0 {
		offsetClause = strings.TrimSpace(query[offsetAt:clauseEnd(offsetAt)])
	}
	if limitAt >= 0 && offsetClause == "" {
		body := strings.TrimSpace(query[limitAt+len("LIMIT") : clauseEnd(limitAt)])
		if comma := strings.IndexByte(body, ','); comma >= 0 {
			if off := strings.TrimSpace(body[:comma]); off != "" && off != "0" {
				offsetClause = "OFFSET " + off
			}
		}
	}

	tailStart := len(query)
	for _, at := range []int{limitAt, offsetAt, fetchAt} {
		if at >= 0 && at < tailStart {
			tailStart = at
		}
	}
	if lockAt >= 0 && lockAt < tailStart {
		tailStart = lockAt
	}
	base := strings.TrimSpace(query[:tailStart])
	locking := ""
	if lockAt >= 0 {
		locking = " " + strings.TrimSpace(query[lockAt:])
	}

	if oracle || (fetchAt >= 0 && limitAt < 0) {
		out := base
		if offsetClause != "" {
			out += " " + offsetClause
			if !strings.Contains(strings.ToUpper(offsetClause), "ROW") {
				out += " ROWS"
			}
		}
		return out + " FETCH FIRST 1 ROWS ONLY" + locking
	}
	out := base + " LIMIT 1"
	if offsetClause != "" {
		out += " " + offsetClause
	}
	return out + locking
}

func limitSQLServer(query string) string {
	found := topLevelKeywords(query, "TOP", "OFFSET", "FETCH")
	if found["FETCH"] >= 0 {
		if clauseHasPlaceholder(query[found["FETCH"]:]) {
			return query
		}
		return strings.TrimSpace(query[:found["FETCH"]]) + " FETCH NEXT 1 ROWS ONLY"
	}
	if found["OFFSET"] >= 0 {
		// TOP cannot be combined with OFFSET; FETCH NEXT can.
		return query + " FETCH NEXT 1 ROWS ONLY"
	}
	if found["TOP"] >= 0 {
		return query
	}
	selectAt := topLevelKeyword(query, "SELECT")
	if selectAt < 0 {
		return query
	}
	insertAt := selectAt + len("SELECT")
	rest := strings.TrimLeft(query[insertAt:], " \t\r\n")
	if len(rest) >= len("DISTINCT") && strings.EqualFold(rest[:len("DISTINCT")], "DISTINCT") &&
		(len(rest) == len("DISTINCT") || !isSQLWordByte(rest[len("DISTINCT")])) {
		distinctAt := strings.Index(query[insertAt:], rest) + insertAt
		insertAt = distinctAt + len("DISTINCT")
	}
	return query[:insertAt] + " TOP (1)" + query[insertAt:]
}

// WithReturning ensures an INSERT/UPDATE/DELETE statement has a RETURNING
// clause. A requested RETURNING list is preserved exactly as written
// (RETURNING id stays RETURNING id); only when no top-level RETURNING is
// present is RETURNING * appended. Occurrences in nested expressions,
// comments, and string literals do not count.
func WithReturning(query string) string {
	query = trimSQLTerminator(query)
	if query == "" || topLevelKeyword(query, "RETURNING") >= 0 {
		return query
	}
	return query + " RETURNING *"
}

// isBindQuestionMark reports whether the '?' at i is a bind marker rather
// than a PostgreSQL JSON operator: ?| and ?& (existence of any/all keys),
// @? (jsonpath), ?? (escaped literal question mark), or the bare existence
// operator in `data ? 'key'`, where an operand precedes and a string literal
// or parameter follows. A '?' after an operator, comma, '(' or keyword is a
// bind marker.
func isBindQuestionMark(s string, i int) bool {
	if i+1 < len(s) {
		switch s[i+1] {
		case '|', '&', '?':
			return false
		}
	}
	prev := i - 1
	for prev >= 0 && (s[prev] == ' ' || s[prev] == '\t' || s[prev] == '\r' || s[prev] == '\n') {
		prev--
	}
	if prev < 0 {
		return true
	}
	if s[prev] == '@' { // @? jsonpath operator
		return false
	}
	if !isSQLWordByte(s[prev]) && s[prev] != ')' && s[prev] != ']' && s[prev] != '\'' && s[prev] != '"' {
		return true
	}
	next := i + 1
	for next < len(s) && (s[next] == ' ' || s[next] == '\t' || s[next] == '\r' || s[next] == '\n') {
		next++
	}
	if next >= len(s) || (s[next] != '\'' && s[next] != '$') {
		return true
	}
	wordEnd := prev + 1
	wordStart := wordEnd
	for wordStart > 0 && isSQLWordByte(s[wordStart-1]) {
		wordStart--
	}
	switch strings.ToUpper(s[wordStart:wordEnd]) {
	case "SELECT", "WHERE", "AND", "OR", "NOT", "IN", "LIKE", "WHEN", "THEN",
		"ELSE", "ON", "BETWEEN", "CASE", "RETURNING", "VALUES", "SET", "HAVING":
		return true
	}
	return false
}

// questionMarkOffsets returns bind-marker offsets while ignoring question marks
// inside SQL literals, quoted identifiers, comments, and dollar-quoted bodies,
// and PostgreSQL JSON operators (?|, ?&, @?, data ? 'key').
func questionMarkOffsets(query string) []int {
	offsets := make([]int, 0, 8)
	for i := 0; i < len(query); {
		if end, ok := skipSQLText(query, i); ok {
			i = end
			continue
		}
		if query[i] == '?' {
			if i+1 < len(query) && query[i+1] == '?' {
				i += 2 // ?? escaped literal
				continue
			}
			if isBindQuestionMark(query, i) {
				offsets = append(offsets, i)
			}
		}
		i++
	}
	return offsets
}
