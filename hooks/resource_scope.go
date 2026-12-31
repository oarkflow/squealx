package hooks

import (
	"context"
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/oarkflow/squealx"
	"github.com/oarkflow/squealx/sqltoken"
)

type ScopeArgsResolver func(ctx context.Context) ([]any, error)

type ScopeDenyCode string

const (
	ScopeDenyMissingContext      ScopeDenyCode = "missing_context"
	ScopeDenyUnknownShape        ScopeDenyCode = "unknown_shape"
	ScopeDenyMissingRule         ScopeDenyCode = "missing_rule"
	ScopeDenyResolverRequired    ScopeDenyCode = "resolver_required"
	ScopeDenyResolverFailed      ScopeDenyCode = "resolver_failed"
	ScopeDenyParamMismatch       ScopeDenyCode = "param_mismatch"
	ScopeDenyUnscopedStatement   ScopeDenyCode = "unscoped_statement"
	ScopeDenyUnsupportedStmtType ScopeDenyCode = "unsupported_statement"
	ScopeDenyBypassNotAllowed    ScopeDenyCode = "bypass_not_allowed"
	ScopeDenyBypassMissingReason ScopeDenyCode = "bypass_missing_reason"
	ScopeDenyBypassTokenRequired ScopeDenyCode = "bypass_token_required"
	ScopeDenyPassthroughBudget   ScopeDenyCode = "passthrough_budget_exceeded"
	ScopeDenyInvalidRule         ScopeDenyCode = "invalid_rule"
	ScopeDenyCrossTenantWrite    ScopeDenyCode = "cross_tenant_write"
)

type ScopeReasonCategory string
type ScopeReasonSeverity string

const (
	ScopeReasonCategoryContext  ScopeReasonCategory = "context"
	ScopeReasonCategoryShape    ScopeReasonCategory = "shape"
	ScopeReasonCategoryRule     ScopeReasonCategory = "rule"
	ScopeReasonCategoryResolver ScopeReasonCategory = "resolver"
	ScopeReasonCategoryBypass   ScopeReasonCategory = "bypass"
	ScopeReasonCategoryBudget   ScopeReasonCategory = "budget"
	ScopeReasonCategoryUnknown  ScopeReasonCategory = "unknown"
)

const (
	ScopeReasonSeverityLow      ScopeReasonSeverity = "low"
	ScopeReasonSeverityMedium   ScopeReasonSeverity = "medium"
	ScopeReasonSeverityHigh     ScopeReasonSeverity = "high"
	ScopeReasonSeverityCritical ScopeReasonSeverity = "critical"
	ScopeReasonSeverityUnknown  ScopeReasonSeverity = "unknown"
)

type ScopeReasonTaxonomy struct {
	Code      ScopeDenyCode
	Category  ScopeReasonCategory
	Severity  ScopeReasonSeverity
	Retryable bool
}

var scopeReasonTaxonomy = map[ScopeDenyCode]ScopeReasonTaxonomy{
	ScopeDenyMissingContext:      {Code: ScopeDenyMissingContext, Category: ScopeReasonCategoryContext, Severity: ScopeReasonSeverityHigh, Retryable: true},
	ScopeDenyUnknownShape:        {Code: ScopeDenyUnknownShape, Category: ScopeReasonCategoryShape, Severity: ScopeReasonSeverityHigh, Retryable: false},
	ScopeDenyMissingRule:         {Code: ScopeDenyMissingRule, Category: ScopeReasonCategoryRule, Severity: ScopeReasonSeverityCritical, Retryable: false},
	ScopeDenyResolverRequired:    {Code: ScopeDenyResolverRequired, Category: ScopeReasonCategoryResolver, Severity: ScopeReasonSeverityHigh, Retryable: false},
	ScopeDenyResolverFailed:      {Code: ScopeDenyResolverFailed, Category: ScopeReasonCategoryResolver, Severity: ScopeReasonSeverityHigh, Retryable: true},
	ScopeDenyParamMismatch:       {Code: ScopeDenyParamMismatch, Category: ScopeReasonCategoryRule, Severity: ScopeReasonSeverityHigh, Retryable: false},
	ScopeDenyUnscopedStatement:   {Code: ScopeDenyUnscopedStatement, Category: ScopeReasonCategoryShape, Severity: ScopeReasonSeverityCritical, Retryable: false},
	ScopeDenyUnsupportedStmtType: {Code: ScopeDenyUnsupportedStmtType, Category: ScopeReasonCategoryShape, Severity: ScopeReasonSeverityMedium, Retryable: false},
	ScopeDenyBypassNotAllowed:    {Code: ScopeDenyBypassNotAllowed, Category: ScopeReasonCategoryBypass, Severity: ScopeReasonSeverityCritical, Retryable: false},
	ScopeDenyBypassMissingReason: {Code: ScopeDenyBypassMissingReason, Category: ScopeReasonCategoryBypass, Severity: ScopeReasonSeverityHigh, Retryable: true},
	ScopeDenyBypassTokenRequired: {Code: ScopeDenyBypassTokenRequired, Category: ScopeReasonCategoryBypass, Severity: ScopeReasonSeverityHigh, Retryable: true},
	ScopeDenyPassthroughBudget:   {Code: ScopeDenyPassthroughBudget, Category: ScopeReasonCategoryBudget, Severity: ScopeReasonSeverityCritical, Retryable: true},
	ScopeDenyInvalidRule:         {Code: ScopeDenyInvalidRule, Category: ScopeReasonCategoryRule, Severity: ScopeReasonSeverityCritical, Retryable: false},
	ScopeDenyCrossTenantWrite:    {Code: ScopeDenyCrossTenantWrite, Category: ScopeReasonCategoryRule, Severity: ScopeReasonSeverityCritical, Retryable: false},
}

func ScopeReasonTaxonomyForCode(code ScopeDenyCode) (ScopeReasonTaxonomy, bool) {
	tax, ok := scopeReasonTaxonomy[code]
	if !ok {
		return ScopeReasonTaxonomy{Code: code, Category: ScopeReasonCategoryUnknown, Severity: ScopeReasonSeverityUnknown}, false
	}
	return tax, true
}

func ScopeReasonTaxonomyFromError(err error) (ScopeReasonTaxonomy, bool) {
	code, ok := ScopeDenyCodeFromError(err)
	if !ok {
		return ScopeReasonTaxonomy{}, false
	}
	return ScopeReasonTaxonomyForCode(code)
}

type ScopeError struct {
	Code    ScopeDenyCode
	Message string
}

func (e *ScopeError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code == "" {
		return e.Message
	}
	if e.Message == "" {
		return string(e.Code)
	}
	return string(e.Code) + ": " + e.Message
}

func ScopeDenyCodeFromError(err error) (ScopeDenyCode, bool) {
	if err == nil {
		return "", false
	}
	se, ok := err.(*ScopeError)
	if !ok {
		return "", false
	}
	return se.Code, true
}

func scopeErr(code ScopeDenyCode, message string) error {
	return &ScopeError{Code: code, Message: message}
}

type ScopeDecisionAction string

const (
	ScopeDecisionScoped      ScopeDecisionAction = "scoped"
	ScopeDecisionRejected    ScopeDecisionAction = "rejected"
	ScopeDecisionBypassed    ScopeDecisionAction = "bypassed"
	ScopeDecisionPassthrough ScopeDecisionAction = "passthrough"
)

type ScopeConfidence string

const (
	ScopeConfidenceHigh   ScopeConfidence = "high"
	ScopeConfidenceMedium ScopeConfidence = "medium"
	ScopeConfidenceLow    ScopeConfidence = "low"
)

type ScopeTableOrigin string

const (
	ScopeTableOriginBase    ScopeTableOrigin = "base_table"
	ScopeTableOriginCTE     ScopeTableOrigin = "cte"
	ScopeTableOriginUnknown ScopeTableOrigin = "unknown"
)

type ScopeLineage struct {
	Table  string
	Alias  string
	Origin ScopeTableOrigin
}

type ScopeDecision struct {
	Action         ScopeDecisionAction
	ReasonCode     ScopeDenyCode
	ReasonCategory ScopeReasonCategory
	ReasonSeverity ScopeReasonSeverity
	Reason         string
	StatementType  string
	Confidence     ScopeConfidence
	Coverage       []string
	Lineage        []ScopeLineage
	MatchedTables  []string
	AppliedRules   []string
	AddedPredicate int
	Query          string
}

type ScopeAuditSink func(ctx context.Context, decision ScopeDecision)

type ScopeBudgetSnapshot struct {
	Enabled        bool
	Threshold      float64
	MinSamples     int
	TotalDecisions int
	Passthroughs   int
	Ratio          float64
	Exceeded       bool
}

type ScopeBudgetSink func(ctx context.Context, snapshot ScopeBudgetSnapshot)

type scopeBypassCtxKey struct{}

type ScopeBypassRequest struct {
	Trusted bool
	Reason  string
}

func WithTrustedScopeBypass(ctx context.Context, reason string) context.Context {
	return context.WithValue(ctx, scopeBypassCtxKey{}, ScopeBypassRequest{Trusted: true, Reason: reason})
}

func ScopeBypassFromContext(ctx context.Context) (ScopeBypassRequest, bool) {
	req, ok := ctx.Value(scopeBypassCtxKey{}).(ScopeBypassRequest)
	if !ok {
		return ScopeBypassRequest{}, false
	}
	return req, true
}

// ScopeRule scopes one table. Table may be schema-qualified
// ("tenant.orders"); qualification must agree with the reference for an
// exact match (see matchRule for ambiguous-reference semantics). With
// Column set, predicates are "<alias>.<Column> = <scope value>" and
// INSERT/UPDATE tenant-column writes are verified or injected. With
// Predicate set, "{{alias}}" and "{{param}}" are substituted; a
// predicate rule without Column cannot enforce INSERT targets.
type ScopeRule struct {
	Table       string
	Column      string
	Predicate   string
	ResolveArgs ScopeArgsResolver
}

type ResourceScopeHook struct {
	defaultResolver             ScopeArgsResolver
	rules                       map[string]compiledScopeRule
	strictMode                  bool
	strictAllTables             bool
	rejectUnknownShapes         bool
	compatibilityMode           bool
	auditSink                   ScopeAuditSink
	allowTrustedBypass          bool
	requireBypassToken          bool
	bypassToken                 string
	passthroughBudgetEnabled    bool
	passthroughBudgetThreshold  float64
	passthroughBudgetMinSamples int
	budgetDecisionCount         int
	budgetPassthroughCount      int
	budgetSink                  ScopeBudgetSink
	budgetMu                    sync.Mutex
	configErr                   string
}

type compiledScopeRule struct {
	TableKey       string // normalized, possibly schema-qualified
	TablePart      string // normalized last part
	Qualified      bool
	TableRaw       string
	Column         string
	ColumnEmit     string // validated column text for generated SQL
	ColumnNorm     string // normalized column name for comparisons
	Predicate      string
	ResolveArgs    ScopeArgsResolver
	ParamCount     int
	HasAliasToken  bool
	HasParamTokens bool
	Invalid        string // non-empty: rule cannot be enforced safely
}

func NewResourceScopeHook(defaultResolver ScopeArgsResolver, rules ...ScopeRule) *ResourceScopeHook {
	index := make(map[string]compiledScopeRule, len(rules))
	configErr := ""
	for _, rule := range rules {
		compiled, ok := compileScopeRule(rule)
		if !ok {
			// Unparseable table: the rule can never match, so fail closed
			// on every query until the configuration is fixed instead of
			// silently leaving that table unscoped.
			if configErr == "" {
				configErr = compiled.Invalid
			}
			continue
		}
		index[compiled.TableKey] = compiled
	}
	return &ResourceScopeHook{
		defaultResolver:    defaultResolver,
		rules:              index,
		requireBypassToken: true,
		bypassToken:        "/* scope:bypass */",
		configErr:          configErr,
	}
}

// compileScopeRule validates a rule. A rule that cannot be enforced safely
// (bad table/column identifier, or neither Column nor Predicate) is kept with
// Invalid set instead of being silently dropped: dropping it would fail open
// for exactly the table the developer meant to protect. Matching such a rule
// is an error; a rule whose table cannot even be parsed makes every query
// through the hook an error until the configuration is fixed.
func compileScopeRule(rule ScopeRule) (compiledScopeRule, bool) {
	parts, ok := parseQualifiedName(rule.Table)
	if !ok || len(parts) == 0 {
		return compiledScopeRule{TableRaw: rule.Table, Invalid: fmt.Sprintf("invalid scope rule table %q", rule.Table)}, false
	}
	compiled := compiledScopeRule{
		TableKey:    strings.Join(parts, "."),
		TablePart:   parts[len(parts)-1],
		Qualified:   len(parts) > 1,
		TableRaw:    rule.Table,
		Column:      strings.TrimSpace(rule.Column),
		Predicate:   strings.TrimSpace(rule.Predicate),
		ResolveArgs: rule.ResolveArgs,
	}
	if compiled.Predicate != "" {
		compiled.ParamCount = strings.Count(compiled.Predicate, "{{param}}")
		compiled.HasAliasToken = strings.Contains(compiled.Predicate, "{{alias}}")
		compiled.HasParamTokens = compiled.ParamCount > 0
		if compiled.Column != "" {
			if emit, valid := validateColumnName(compiled.Column); valid {
				compiled.ColumnEmit = emit
				compiled.ColumnNorm = normalizeNamePart(compiled.Column)
			}
			// A custom predicate with an unusable Column is still enforceable
			// for reads; Column is only needed for INSERT/UPDATE-set checks,
			// which then fail closed in strict mode.
		}
		return compiled, true
	}
	if compiled.Column == "" {
		compiled.Invalid = fmt.Sprintf("scope rule for table %q has neither Column nor Predicate", rule.Table)
		return compiled, true
	}
	emit, valid := validateColumnName(compiled.Column)
	if !valid {
		compiled.Invalid = fmt.Sprintf("scope rule for table %q has invalid column %q", rule.Table, rule.Column)
		return compiled, true
	}
	compiled.ColumnEmit = emit
	compiled.ColumnNorm = normalizeNamePart(compiled.Column)
	compiled.ParamCount = 1
	compiled.HasParamTokens = true
	return compiled, true
}

// parseQualifiedName parses "table", "schema.table" or
// `catalog."my schema".table` into normalized parts. Unquoted parts fold to
// lower case; quoted parts keep their exact content, so a quoted "Orders"
// does not silently match an unquoted orders reference.
func parseQualifiedName(value string) ([]string, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, false
	}
	infos := buildTokenInfos(sqltoken.Tokenize(value, fullSQLTokenizerConfig()))
	parts := make([]string, 0, 3)
	expectPart := true
	for i := 0; i < len(infos); {
		info := infos[i]
		if info.token.Type == sqltoken.Whitespace || info.token.Type == sqltoken.Comment {
			i++
			continue
		}
		if info.token.Type == sqltoken.Punctuation && strings.TrimSpace(info.token.Text) == "." {
			if expectPart {
				return nil, false
			}
			expectPart = true
			i++
			continue
		}
		if !expectPart {
			return nil, false
		}
		raw, next, ok := parseNamePartAt(infos, i)
		if !ok {
			return nil, false
		}
		parts = append(parts, normalizeNamePart(raw))
		expectPart = false
		i = next
	}
	if expectPart || len(parts) == 0 {
		return nil, false
	}
	return parts, true
}

// normalizeNamePart unquotes one identifier part. Quoted content is preserved
// exactly (with doubled-quote escapes resolved); unquoted names fold lower.
func normalizeNamePart(value string) string {
	value = strings.TrimSpace(value)
	if len(value) >= 2 {
		switch {
		case value[0] == '"' && value[len(value)-1] == '"':
			return strings.ReplaceAll(value[1:len(value)-1], `""`, `"`)
		case value[0] == '`' && value[len(value)-1] == '`':
			return strings.ReplaceAll(value[1:len(value)-1], "``", "`")
		case value[0] == '[' && value[len(value)-1] == ']':
			return strings.ReplaceAll(value[1:len(value)-1], "]]", "]")
		}
	}
	return strings.ToLower(value)
}

func isQuotedName(value string) bool {
	value = strings.TrimSpace(value)
	if len(value) < 2 {
		return false
	}
	return (value[0] == '"' && value[len(value)-1] == '"') ||
		(value[0] == '`' && value[len(value)-1] == '`') ||
		(value[0] == '[' && value[len(value)-1] == ']')
}

var plainIdentifierRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]*$`)

// validateColumnName accepts a single plain or quoted identifier and returns
// the text to emit in generated SQL. Anything else (dots, spaces, operators)
// is rejected so a rule column can never smuggle SQL into a predicate.
func validateColumnName(column string) (string, bool) {
	column = strings.TrimSpace(column)
	if plainIdentifierRe.MatchString(column) {
		return column, true
	}
	if isQuotedName(column) {
		inner := normalizeNamePart(column)
		if inner != "" && !strings.ContainsAny(inner, "\x00") {
			return column, true
		}
	}
	return "", false
}

// quoteQualifier renders a table alias for use as a predicate qualifier. The
// alias text is taken verbatim from the query, so an already-quoted alias
// keeps its quoting and case. A plain alias is emitted as written unless it
// is a reserved word, in which case it is quoted for the driver in ctx
// (double quotes by default, backticks for MySQL, brackets for SQL Server).
func quoteQualifier(ctx context.Context, alias string) (string, error) {
	alias = strings.TrimSpace(alias)
	if alias == "" {
		return "", scopeErr(ScopeDenyUnknownShape, "resource scope cannot determine table alias")
	}
	if isQuotedName(alias) {
		if normalizeNamePart(alias) == "" {
			return "", scopeErr(ScopeDenyUnknownShape, "resource scope cannot use empty quoted alias")
		}
		return alias, nil
	}
	if !plainIdentifierRe.MatchString(alias) {
		return "", scopeErr(ScopeDenyUnknownShape, fmt.Sprintf("resource scope cannot safely qualify predicate with alias %q", alias))
	}
	if !isReservedQualifierWord(alias) {
		return alias, nil
	}
	driverName, _ := squealx.DriverNameFromContext(ctx)
	switch strings.ToLower(driverName) {
	case "mysql", "mariadb":
		return "`" + alias + "`", nil
	case "sqlserver", "sql-server", "ms-sql", "mssql":
		return "[" + alias + "]", nil
	default:
		return `"` + alias + `"`, nil
	}
}

func isReservedQualifierWord(word string) bool {
	switch strings.ToUpper(word) {
	case "ORDER", "GROUP", "WHERE", "SELECT", "FROM", "JOIN", "LEFT", "RIGHT",
		"FULL", "INNER", "OUTER", "CROSS", "ON", "USING", "UNION", "LIMIT",
		"OFFSET", "HAVING", "WINDOW", "CASE", "WHEN", "THEN", "ELSE", "END",
		"AND", "OR", "NOT", "NULL", "TRUE", "FALSE", "USER", "CURRENT_USER",
		"SESSION_USER", "CHECK", "CONSTRAINT", "PRIMARY", "REFERENCES",
		"TABLE", "INDEX", "VIEW", "INTO", "VALUES", "SET", "RETURNING":
		return true
	default:
		return false
	}
}

func (h *ResourceScopeHook) SetStrictMode(strict bool) *ResourceScopeHook {
	h.strictMode = strict
	return h
}

func (h *ResourceScopeHook) SetStrictAllTables(strict bool) *ResourceScopeHook {
	h.strictAllTables = strict
	return h
}

func (h *ResourceScopeHook) SetRejectUnknownShapes(reject bool) *ResourceScopeHook {
	h.rejectUnknownShapes = reject
	return h
}

func (h *ResourceScopeHook) SetCompatibilityMode(compat bool) *ResourceScopeHook {
	h.compatibilityMode = compat
	return h
}

func (h *ResourceScopeHook) SetPassthroughBudget(threshold float64, minSamples int) *ResourceScopeHook {
	if threshold <= 0 || threshold > 1 {
		h.passthroughBudgetEnabled = false
		h.passthroughBudgetThreshold = 0
		h.passthroughBudgetMinSamples = 0
		return h
	}
	if minSamples < 1 {
		minSamples = 1
	}
	h.passthroughBudgetEnabled = true
	h.passthroughBudgetThreshold = threshold
	h.passthroughBudgetMinSamples = minSamples
	return h
}

func (h *ResourceScopeHook) SetBudgetSink(sink ScopeBudgetSink) *ResourceScopeHook {
	h.budgetSink = sink
	return h
}

func (h *ResourceScopeHook) BudgetSnapshot() ScopeBudgetSnapshot {
	h.budgetMu.Lock()
	defer h.budgetMu.Unlock()
	return h.currentBudgetSnapshotLocked()
}

func (h *ResourceScopeHook) SetAuditSink(sink ScopeAuditSink) *ResourceScopeHook {
	h.auditSink = sink
	return h
}

func (h *ResourceScopeHook) SetAllowTrustedBypass(allow bool) *ResourceScopeHook {
	h.allowTrustedBypass = allow
	return h
}

func (h *ResourceScopeHook) SetRequireBypassToken(require bool) *ResourceScopeHook {
	h.requireBypassToken = require
	return h
}

func (h *ResourceScopeHook) SetBypassToken(token string) *ResourceScopeHook {
	token = strings.TrimSpace(token)
	if token != "" {
		h.bypassToken = token
	}
	return h
}

func (h *ResourceScopeHook) emitAudit(ctx context.Context, decision ScopeDecision) {
	if decision.ReasonCode != "" && (decision.ReasonCategory == "" || decision.ReasonSeverity == "") {
		if tax, ok := ScopeReasonTaxonomyForCode(decision.ReasonCode); ok {
			if decision.ReasonCategory == "" {
				decision.ReasonCategory = tax.Category
			}
			if decision.ReasonSeverity == "" {
				decision.ReasonSeverity = tax.Severity
			}
		}
	}
	snapshot := h.recordBudgetDecision(decision)
	if h.auditSink != nil {
		h.auditSink(ctx, decision)
	}
	if h.budgetSink != nil {
		h.budgetSink(ctx, snapshot)
	}
}

func (h *ResourceScopeHook) recordBudgetDecision(decision ScopeDecision) ScopeBudgetSnapshot {
	h.budgetMu.Lock()
	defer h.budgetMu.Unlock()
	h.budgetDecisionCount++
	if decision.Action == ScopeDecisionPassthrough {
		h.budgetPassthroughCount++
	}
	return h.currentBudgetSnapshotLocked()
}

func (h *ResourceScopeHook) currentBudgetSnapshotLocked() ScopeBudgetSnapshot {
	ratio := 0.0
	if h.budgetDecisionCount > 0 {
		ratio = float64(h.budgetPassthroughCount) / float64(h.budgetDecisionCount)
	}
	exceeded := false
	if h.passthroughBudgetEnabled &&
		h.budgetDecisionCount >= h.passthroughBudgetMinSamples &&
		ratio > h.passthroughBudgetThreshold {
		exceeded = true
	}
	return ScopeBudgetSnapshot{
		Enabled:        h.passthroughBudgetEnabled,
		Threshold:      h.passthroughBudgetThreshold,
		MinSamples:     h.passthroughBudgetMinSamples,
		TotalDecisions: h.budgetDecisionCount,
		Passthroughs:   h.budgetPassthroughCount,
		Ratio:          ratio,
		Exceeded:       exceeded,
	}
}

func (h *ResourceScopeHook) enforcePassthroughBudget(ctx context.Context, decision ScopeDecision) error {
	if !h.passthroughBudgetEnabled || decision.Action != ScopeDecisionPassthrough {
		return nil
	}
	h.budgetMu.Lock()
	projectedTotal := h.budgetDecisionCount + 1
	projectedPassthrough := h.budgetPassthroughCount + 1
	ratio := float64(projectedPassthrough) / float64(projectedTotal)
	exceeds := projectedTotal >= h.passthroughBudgetMinSamples && ratio > h.passthroughBudgetThreshold
	h.budgetMu.Unlock()
	if !exceeds {
		return nil
	}
	err := scopeErr(ScopeDenyPassthroughBudget, fmt.Sprintf("resource scope passthrough budget exceeded: ratio %.4f > %.4f", ratio, h.passthroughBudgetThreshold))
	reject := decision
	reject.Action = ScopeDecisionRejected
	reject.ReasonCode = ScopeDenyPassthroughBudget
	reject.Reason = err.Error()
	reject.ReasonCategory = ScopeReasonCategoryBudget
	reject.ReasonSeverity = ScopeReasonSeverityCritical
	h.emitAudit(ctx, reject)
	return err
}

func ArgsFromContextValue(key any) ScopeArgsResolver {
	return func(ctx context.Context) ([]any, error) {
		v := ctx.Value(key)
		if v == nil {
			return nil, scopeErr(ScopeDenyMissingContext, fmt.Sprintf("resource scope value missing in context for key %v", key))
		}
		return []any{v}, nil
	}
}

// rewriteState carries per-query state shared by every nested statement
// rewrite: named-parameter mode and the scope values injected into it.
//
// Named-parameter contract (see also the package report): when the query
// contains :named placeholders and no positional placeholders, hooks are
// assumed to run BEFORE named expansion, with args == [mapOrStruct]. The
// scope hook then rewrites predicates to :__squealx_scope_N placeholders and
// returns args == [copy] where copy is a map[string]any (or []map[string]any
// for a batch slice) containing the caller's values plus the injected scope
// keys. The caller's map/struct is never mutated. A struct is converted to a
// map using `db` tags, falling back to squealx.NameMapper, with embedded
// structs flattened the way the named binder resolves them; a custom
// DB.MapperFunc is not visible to the hook, so such callers should pass a
// map. If the plumbing instead expands named parameters before hooks, the
// hook simply sees positional placeholders and this path never triggers.
type rewriteState struct {
	named         bool
	existingNames map[string]struct{}
	injected      map[string]any
	seq           int
	container     any // map[string]any or []map[string]any, prepared lazily
	containerMaps []map[string]any
	prepared      bool
	prepareErr    error
	originalArgs  []any
	resolved      map[string][]any
}

func newRewriteState(query string, args []any) *rewriteState {
	scan := scanPlaceholders(query)
	state := &rewriteState{originalArgs: args}
	if len(scan.named) > 0 {
		state.named = true
		state.existingNames = make(map[string]struct{}, len(scan.named))
		for _, name := range scan.named {
			state.existingNames[name] = struct{}{}
		}
	}
	return state
}

// prepareContainer converts the single named argument into map form. It is
// only called when a scope value actually has to be injected or verified, so
// a named query that matches no rule passes through with its original arg
// untouched.
func (s *rewriteState) prepareContainer() error {
	if s.prepared {
		return s.prepareErr
	}
	s.prepared = true
	if len(s.originalArgs) != 1 {
		s.prepareErr = scopeErr(ScopeDenyParamMismatch, fmt.Sprintf(
			"resource scope: named query must reach hooks with exactly one map/struct argument, got %d arguments; "+
				"expand named parameters before hooks or pass a single map/struct", len(s.originalArgs)))
		return s.prepareErr
	}
	container, maps, err := namedArgToMaps(s.originalArgs[0])
	if err != nil {
		s.prepareErr = err
		return err
	}
	s.container = container
	s.containerMaps = maps
	return nil
}

// allocateNamed stores value under a fresh :__squealx_scope_N name that does
// not collide with a placeholder already in the query or a key the caller
// supplied, and returns the placeholder text.
func (s *rewriteState) allocateNamed(value any) (string, error) {
	if err := s.prepareContainer(); err != nil {
		return "", err
	}
	for {
		name := "__squealx_scope_" + strconv.Itoa(s.seq)
		s.seq++
		if _, exists := s.existingNames[name]; exists {
			continue
		}
		if _, exists := s.injected[name]; exists {
			continue
		}
		collision := false
		for _, m := range s.containerMaps {
			if _, exists := m[name]; exists {
				collision = true
				break
			}
		}
		if collision {
			continue
		}
		if s.injected == nil {
			s.injected = make(map[string]any)
		}
		s.injected[name] = value
		return ":" + name, nil
	}
}

// finalizeArgs merges injected scope values into the prepared container
// copies and returns the argument slice to hand back. Without injection the
// rewritten positional args are returned unchanged.
func (s *rewriteState) finalizeArgs(args []any) []any {
	if !s.named || len(s.injected) == 0 {
		return args
	}
	for _, m := range s.containerMaps {
		for name, value := range s.injected {
			m[name] = value
		}
	}
	return []any{s.container}
}

// namedArgToMaps converts a named-query argument to map form without
// mutating the caller's value. Supported shapes mirror the named binder:
// map[string]T, struct / *struct, and slices/arrays of those (batch).
func namedArgToMaps(arg any) (any, []map[string]any, error) {
	if arg == nil {
		return nil, nil, scopeErr(ScopeDenyParamMismatch,
			"resource scope: named query argument is nil; pass a map or struct so the scope value can be injected")
	}
	v := reflect.ValueOf(arg)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil, nil, scopeErr(ScopeDenyParamMismatch,
				"resource scope: named query argument is a nil pointer; pass a map or struct so the scope value can be injected")
		}
		// A pointer to a slice/map/struct is dereferenced; a pointer to a
		// scalar falls through to the unsupported error below.
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Map:
		m, err := mapValueToStringAny(v)
		if err != nil {
			return nil, nil, err
		}
		return m, []map[string]any{m}, nil
	case reflect.Struct:
		m := structValueToMap(v)
		return m, []map[string]any{m}, nil
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			break
		}
		if v.Len() == 0 {
			return nil, nil, scopeErr(ScopeDenyParamMismatch,
				"resource scope: named batch argument is empty; cannot inject scope value")
		}
		maps := make([]map[string]any, 0, v.Len())
		for i := 0; i < v.Len(); i++ {
			elem := v.Index(i)
			for elem.Kind() == reflect.Pointer {
				if elem.IsNil() {
					return nil, nil, scopeErr(ScopeDenyParamMismatch,
						"resource scope: named batch element is nil; cannot inject scope value")
				}
				elem = elem.Elem()
			}
			switch elem.Kind() {
			case reflect.Map:
				m, err := mapValueToStringAny(elem)
				if err != nil {
					return nil, nil, err
				}
				maps = append(maps, m)
			case reflect.Struct:
				maps = append(maps, structValueToMap(elem))
			default:
				return nil, nil, scopeErr(ScopeDenyParamMismatch, fmt.Sprintf(
					"resource scope: named batch element of type %T is not a map or struct; cannot inject scope value", v.Index(i).Interface()))
			}
		}
		return maps, maps, nil
	}
	return nil, nil, scopeErr(ScopeDenyParamMismatch, fmt.Sprintf(
		"resource scope: named query argument of type %T is not a map or struct; cannot inject scope value", arg))
}

func mapValueToStringAny(v reflect.Value) (map[string]any, error) {
	if v.Type().Key().Kind() != reflect.String {
		return nil, scopeErr(ScopeDenyParamMismatch, fmt.Sprintf(
			"resource scope: named query map key type %s is not string; cannot inject scope value", v.Type().Key()))
	}
	out := make(map[string]any, v.Len())
	iter := v.MapRange()
	for iter.Next() {
		out[iter.Key().String()] = iter.Value().Interface()
	}
	return out, nil
}

// structValueToMap flattens a struct the way the named binder resolves field
// names: `db` tag name if present, otherwise squealx.NameMapper(field name);
// "-" fields are skipped; embedded structs without a tag are promoted,
// embedded/nested structs with a name contribute "name.field" paths as well
// as the struct value itself under "name". Shallower fields win over deeper
// ones, matching embedded-override resolution.
func structValueToMap(v reflect.Value) map[string]any {
	out := make(map[string]any)
	type item struct {
		value  reflect.Value
		prefix string
		depth  int
	}
	queue := []item{{value: v}}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		if current.depth > 16 {
			continue
		}
		sv := current.value
		for sv.Kind() == reflect.Pointer {
			if sv.IsNil() {
				sv = reflect.Value{}
				break
			}
			sv = sv.Elem()
		}
		if !sv.IsValid() || sv.Kind() != reflect.Struct {
			continue
		}
		st := sv.Type()
		for i := 0; i < st.NumField(); i++ {
			field := st.Field(i)
			name, hasTag := structFieldBindName(field)
			if name == "-" {
				continue
			}
			fv := sv.Field(i)
			if field.Anonymous {
				et := field.Type
				for et.Kind() == reflect.Pointer {
					et = et.Elem()
				}
				if et.Kind() == reflect.Struct {
					prefix := current.prefix
					if hasTag && name != "" {
						prefix = joinBindPath(current.prefix, name)
						if fv.CanInterface() {
							setIfAbsent(out, prefix, fv.Interface())
						}
					}
					queue = append(queue, item{value: fv, prefix: prefix, depth: current.depth + 1})
					continue
				}
			}
			if len(field.PkgPath) != 0 {
				// Unexported non-embedded field: the binder cannot use it.
				continue
			}
			if name == "" {
				continue
			}
			key := joinBindPath(current.prefix, name)
			if fv.CanInterface() {
				setIfAbsent(out, key, fv.Interface())
			}
			et := field.Type
			for et.Kind() == reflect.Pointer {
				et = et.Elem()
			}
			if et.Kind() == reflect.Struct {
				queue = append(queue, item{value: fv, prefix: key, depth: current.depth + 1})
			}
		}
	}
	return out
}

func structFieldBindName(field reflect.StructField) (name string, hasTag bool) {
	if tag, ok := field.Tag.Lookup("db"); ok {
		name = strings.Split(tag, ",")[0]
		return name, true
	}
	if squealx.NameMapper != nil {
		return squealx.NameMapper(field.Name), false
	}
	return strings.ToLower(field.Name), false
}

func joinBindPath(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

func setIfAbsent(m map[string]any, key string, value any) {
	if _, exists := m[key]; !exists {
		m[key] = value
	}
}

func (h *ResourceScopeHook) Before(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	containsBypassToken := h.bypassToken != "" && strings.Contains(strings.ToLower(query), strings.ToLower(h.bypassToken))
	if req, ok := ScopeBypassFromContext(ctx); ok {
		if !h.allowTrustedBypass || !req.Trusted {
			err := scopeErr(ScopeDenyBypassNotAllowed, "trusted bypass is not allowed")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, ReasonCode: ScopeDenyBypassNotAllowed, Reason: err.Error(), Query: query})
			return ctx, query, args, err
		}
		if strings.TrimSpace(req.Reason) == "" {
			err := scopeErr(ScopeDenyBypassMissingReason, "trusted bypass reason is required")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, ReasonCode: ScopeDenyBypassMissingReason, Reason: err.Error(), Query: query})
			return ctx, query, args, err
		}
		if h.requireBypassToken && !containsBypassToken {
			err := scopeErr(ScopeDenyBypassTokenRequired, "trusted bypass requires per-query bypass token")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, ReasonCode: ScopeDenyBypassTokenRequired, Reason: err.Error(), Query: query})
			return ctx, query, args, err
		}
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionBypassed, Reason: req.Reason, Query: query})
		return ctx, query, args, nil
	}

	if containsBypassToken {
		err := scopeErr(ScopeDenyBypassNotAllowed, "per-query bypass token requires trusted bypass context")
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, ReasonCode: ScopeDenyBypassNotAllowed, Reason: err.Error(), Query: query})
		return ctx, query, args, err
	}

	if h.configErr != "" {
		err := scopeErr(ScopeDenyInvalidRule, "resource scope hook misconfigured: "+h.configErr)
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, ReasonCode: ScopeDenyInvalidRule, Reason: err.Error(), Query: query})
		return ctx, query, args, err
	}

	if len(h.rules) == 0 {
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, Reason: "no rules configured", Query: query})
		return ctx, query, args, nil
	}

	state := newRewriteState(query, args)
	if state.named && h.strictMode {
		// Mixing :named with positional placeholders cannot be bound
		// unambiguously by the named binder, so strict mode fails closed.
		// A bare ? is exempt on PostgreSQL-family drivers, where it is the
		// jsonb existence operator rather than a placeholder.
		scan := scanPlaceholders(query)
		driverName, _ := squealx.DriverNameFromContext(ctx)
		questionIsOperator := false
		if kind, ok := placeholderKindForDriver(driverName); ok && kind == placeholderDollar {
			questionIsOperator = true
		}
		if scan.hasDollar || scan.hasAt || (scan.question > 0 && !questionIsOperator) {
			err := scopeErr(ScopeDenyParamMismatch,
				"resource scope rejected query mixing :named and positional placeholders in strict mode")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, ReasonCode: ScopeDenyParamMismatch, Reason: err.Error(), Query: query})
			return ctx, query, args, err
		}
	}
	if h.strictMode && hasNumberedQuestionPlaceholder(query) {
		err := scopeErr(ScopeDenyUnknownShape,
			"resource scope rejected numbered ?NNN placeholders in strict mode; argument order cannot be rewritten safely")
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Query: query})
		return ctx, query, args, err
	}

	newQuery, newArgs, err := h.rewrite(ctx, query, args, state)
	if err != nil {
		return ctx, query, args, err
	}
	return ctx, newQuery, state.finalizeArgs(newArgs), nil
}

func hasNumberedQuestionPlaceholder(query string) bool {
	tokens := sqltoken.Tokenize(query, fullSQLTokenizerConfig())
	for i := 0; i+1 < len(tokens); i++ {
		if tokens[i].Type == sqltoken.QuestionMark && tokens[i+1].Type == sqltoken.Number {
			return true
		}
	}
	return false
}

func (h *ResourceScopeHook) rewrite(ctx context.Context, query string, args []any, state *rewriteState) (string, []any, error) {
	segments := splitTopLevelStatements(query)
	if len(segments) == 0 {
		return query, args, nil
	}
	currentQuery := query
	currentArgs := args
	for i := len(segments) - 1; i >= 0; i-- {
		seg := segments[i]
		argPrefix := countQuestionMarksBefore(currentQuery, seg.start)
		rewritten, updatedArgs, _, err := h.rewriteStatement(ctx, currentQuery[seg.start:seg.end], currentArgs, argPrefix, nil, state)
		if err != nil {
			return query, args, err
		}
		currentQuery = currentQuery[:seg.start] + rewritten + currentQuery[seg.end:]
		currentArgs = updatedArgs
	}
	return currentQuery, currentArgs, nil
}

// rewriteStatement rewrites one statement and returns how many scope
// predicates/enforcements were applied in its subtree, so a statement with
// no table refs of its own (SELECT (SELECT ...), (SELECT ...), CTE-only
// outer select) can tell whether it was actually scoped by a nested rewrite.
func (h *ResourceScopeHook) rewriteStatement(ctx context.Context, statement string, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState) (string, []any, int, error) {
	infos := buildTokenInfos(sqltoken.Tokenize(statement, fullSQLTokenizerConfig()))
	if len(infos) == 0 {
		return statement, args, 0, nil
	}
	firstIdx := firstSignificantIndex(infos)
	if firstIdx < 0 {
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, Reason: "empty statement", Confidence: ScopeConfidenceLow, Query: statement})
		return statement, args, 0, nil
	}
	firstWord := ""
	if isWord(infos[firstIdx].token) {
		firstWord = strings.ToUpper(strings.TrimSpace(infos[firstIdx].token.Text))
	}
	coverage := collectCoverage(statement, infos)

	switch firstWord {
	case "WITH":
		return h.rewriteWith(ctx, statement, infos, args, argPrefix, inheritedCTEs, state, coverage)
	case "EXPLAIN":
		return h.rewriteExplain(ctx, statement, infos, args, argPrefix, inheritedCTEs, state)
	case "CREATE":
		return h.rewriteCreate(ctx, statement, infos, args, argPrefix, inheritedCTEs, state, coverage)
	case "INSERT", "REPLACE":
		return h.rewriteInsert(ctx, statement, infos, args, argPrefix, inheritedCTEs, state, coverage)
	case "TABLE":
		// TABLE t is shorthand for SELECT * FROM ONLY t.
		rest := statement[infos[firstIdx].end:]
		return h.rewriteStatement(ctx, "SELECT * FROM "+strings.TrimSpace(rest), args, argPrefix, inheritedCTEs, state)
	}

	// Set operations: rewrite each operand exactly once. Operands may be
	// parenthesized; the parenthesized case below handles those.
	if setSegments := splitTopLevelSetOperands(statement, infos); len(setSegments) > 1 {
		current := statement
		currentArgs := args
		total := 0
		for i := len(setSegments) - 1; i >= 0; i-- {
			seg := setSegments[i]
			subPrefix := argPrefix + countQuestionMarksBefore(current, seg.start)
			rewritten, updatedArgs, scoped, err := h.rewriteStatement(ctx, current[seg.start:seg.end], currentArgs, subPrefix, inheritedCTEs, state)
			if err != nil {
				return statement, args, 0, err
			}
			current = current[:seg.start] + rewritten + current[seg.end:]
			currentArgs = updatedArgs
			total += scoped
		}
		return current, currentArgs, total, nil
	}

	// Parenthesized statement: (SELECT ...), ((SELECT ...)) [ORDER BY ...].
	if infos[firstIdx].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[firstIdx].token.Text) == "(" {
		return h.rewriteParenthesized(ctx, statement, infos, firstIdx, args, argPrefix, inheritedCTEs, state, coverage)
	}

	// Every direct child statement (scalar subquery, IN/EXISTS subquery,
	// derived table, CASE subquery, ...) is scoped exactly once, regardless
	// of the preceding keyword. Previously only a whitelist of preceding
	// keywords was rewritten, which leaked scalar subqueries such as
	// SELECT COALESCE((SELECT MAX(id) FROM pipelines), 0).
	statement, args, childScoped, err := h.rewriteDirectChildren(ctx, statement, args, argPrefix, inheritedCTEs, state, nil)
	if err != nil {
		return statement, args, 0, err
	}

	switch firstWord {
	case "SELECT", "UPDATE", "DELETE", "MERGE":
		return h.rewriteOwnLevel(ctx, statement, firstWord, args, argPrefix, inheritedCTEs, state, childScoped)
	default:
		return h.rewriteUnsupported(ctx, statement, firstWord, args, coverage, childScoped)
	}
}

func (h *ResourceScopeHook) rewriteWith(ctx context.Context, statement string, infos []tokenInfo, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState, coverage []string) (string, []any, int, error) {
	mainIdx := mainStatementStart(infos)
	if mainIdx < 0 {
		if h.compatibilityMode {
			decision := ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: "WITH", Reason: "compatibility mode passthrough: WITH without main body", Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement}
			if err := h.enforcePassthroughBudget(ctx, decision); err != nil {
				return statement, args, 0, err
			}
			h.emitAudit(ctx, decision)
			return statement, args, 0, nil
		}
		if h.strictMode || h.rejectUnknownShapes {
			err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected WITH statement without main body")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: "WITH", ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement})
			return statement, args, 0, err
		}
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: "WITH", Reason: "WITH without main body", Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement})
		return statement, args, 0, nil
	}
	cteNames := mergeCTESets(inheritedCTEs, collectCTENames(infos))
	// CTE bodies (including data-modifying CTEs) live before the main body;
	// rewrite direct children in that region only, then recurse into the
	// main body, so nothing is rewritten twice.
	head := statement[:mainIdx]
	rewrittenHead, updatedArgs, headScoped, err := h.rewriteDirectChildren(ctx, head, args, argPrefix, cteNames, state, nil)
	if err != nil {
		return statement, args, 0, err
	}
	body := statement[mainIdx:]
	rewrittenBody, updatedArgs, bodyScoped, err := h.rewriteStatement(ctx, body, updatedArgs, argPrefix+countQuestionMarksBefore(statement, mainIdx), cteNames, state)
	if err != nil {
		return statement, args, 0, err
	}
	return rewrittenHead + rewrittenBody, updatedArgs, headScoped + bodyScoped, nil
}

func (h *ResourceScopeHook) rewriteExplain(ctx context.Context, statement string, infos []tokenInfo, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState) (string, []any, int, error) {
	// EXPLAIN [(options)] [ANALYZE] [VERBOSE] <statement>
	idx := firstSignificantIndex(infos)
	idx = nextSignificantIndex(infos, idx+1)
	if idx < len(infos) && infos[idx].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[idx].token.Text) == "(" {
		closeIdx := matchingParenIndex(infos, idx)
		if closeIdx < 0 {
			return h.rejectUnknown(ctx, statement, "EXPLAIN", args, "unbalanced EXPLAIN options")
		}
		idx = nextSignificantIndex(infos, closeIdx+1)
	}
	for idx < len(infos) && isWord(infos[idx].token) {
		word := strings.ToUpper(strings.TrimSpace(infos[idx].token.Text))
		if word == "ANALYZE" || word == "VERBOSE" || word == "QUERY" || word == "PLAN" {
			idx = nextSignificantIndex(infos, idx+1)
			continue
		}
		break
	}
	if idx >= len(infos) {
		return h.rejectUnknown(ctx, statement, "EXPLAIN", args, "EXPLAIN without statement")
	}
	start := infos[idx].start
	rewritten, updatedArgs, scoped, err := h.rewriteStatement(ctx, statement[start:], args, argPrefix+countQuestionMarksBefore(statement, start), inheritedCTEs, state)
	if err != nil {
		return statement, args, 0, err
	}
	return statement[:start] + rewritten, updatedArgs, scoped, nil
}

func (h *ResourceScopeHook) rewriteCreate(ctx context.Context, statement string, infos []tokenInfo, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState, coverage []string) (string, []any, int, error) {
	// CREATE [TEMP|TEMPORARY|UNLOGGED] TABLE [IF NOT EXISTS] name [(cols)] AS <query>
	// is scoped by rewriting the query. CREATE VIEW is not rewritten: a
	// placeholder predicate cannot live in a view definition, so strict mode
	// rejects it and non-strict passes it through (documented limitation;
	// scope the view definition manually or use a trusted bypass).
	isView := false
	asIdx := -1
	for i, info := range infos {
		if info.depth != 0 || !isWord(info.token) {
			continue
		}
		word := strings.ToUpper(strings.TrimSpace(info.token.Text))
		if word == "VIEW" {
			isView = true
		}
		if word == "AS" {
			next := nextSignificantIndex(infos, i+1)
			if next < len(infos) {
				nextWord := ""
				if isWord(infos[next].token) {
					nextWord = strings.ToUpper(strings.TrimSpace(infos[next].token.Text))
				}
				if nextWord == "SELECT" || nextWord == "WITH" || nextWord == "TABLE" || nextWord == "VALUES" ||
					(infos[next].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[next].token.Text) == "(") {
					asIdx = infos[next].start
				}
			}
			break
		}
	}
	if isView || asIdx < 0 {
		return h.rewriteUnsupported(ctx, statement, "CREATE", args, coverage, 0)
	}
	rewritten, updatedArgs, scoped, err := h.rewriteStatement(ctx, statement[asIdx:], args, argPrefix+countQuestionMarksBefore(statement, asIdx), inheritedCTEs, state)
	if err != nil {
		return statement, args, 0, err
	}
	return statement[:asIdx] + rewritten, updatedArgs, scoped, nil
}

func (h *ResourceScopeHook) rewriteParenthesized(ctx context.Context, statement string, infos []tokenInfo, openIdx int, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState, coverage []string) (string, []any, int, error) {
	closeIdx := matchingParenIndex(infos, openIdx)
	if closeIdx < 0 {
		return h.rejectUnknown(ctx, statement, "SELECT", args, "unbalanced parentheses")
	}
	innerStart := infos[openIdx].end
	innerEnd := infos[closeIdx].start
	inner := statement[innerStart:innerEnd]
	if strings.TrimSpace(inner) == "" {
		return h.rejectUnknown(ctx, statement, "SELECT", args, "empty parenthesized statement")
	}
	rewrittenInner, updatedArgs, scoped, err := h.rewriteStatement(ctx, inner, args, argPrefix+countQuestionMarksBefore(statement, innerStart), inheritedCTEs, state)
	if err != nil {
		return statement, args, 0, err
	}
	// Trailing text may only be ordering/limiting/locking clauses; anything
	// else (for example a second unparenthesized operand the set splitter
	// did not recognize) fails closed in strict mode.
	trailing := statement[infos[closeIdx].end:]
	if !isBenignTrailingClause(trailing) {
		if h.strictMode || h.rejectUnknownShapes {
			return h.rejectUnknown(ctx, statement, "SELECT", args, "unrecognized clause after parenthesized statement")
		}
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: "SELECT", Reason: "parenthesized statement scoped; unrecognized trailing clause passed through in non-strict mode", Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement})
	}
	return statement[:innerStart] + rewrittenInner + statement[innerEnd:], updatedArgs, scoped, nil
}

func isBenignTrailingClause(trailing string) bool {
	infos := buildTokenInfos(sqltoken.Tokenize(trailing, fullSQLTokenizerConfig()))
	first := firstSignificantIndex(infos)
	if first < 0 {
		return true
	}
	if infos[first].token.Type == sqltoken.Semicolon {
		return true
	}
	switch wordAt(infos, first) {
	case "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR":
	default:
		return false
	}
	for i, info := range infos {
		if info.depth != 0 || !isWord(info.token) {
			continue
		}
		switch wordAt(infos, i) {
		case "SELECT", "UNION", "EXCEPT", "INTERSECT", "INTERSECTION", "MINUS",
			"WHERE", "JOIN", "FROM", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH":
			return false
		}
	}
	return true
}

func (h *ResourceScopeHook) rejectUnknown(ctx context.Context, statement, statementType string, args []any, reason string) (string, []any, int, error) {
	if h.compatibilityMode {
		decision := ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: "compatibility mode passthrough: " + reason, Confidence: ScopeConfidenceLow, Query: statement}
		if err := h.enforcePassthroughBudget(ctx, decision); err != nil {
			return statement, args, 0, err
		}
		h.emitAudit(ctx, decision)
		return statement, args, 0, nil
	}
	if h.strictMode || h.rejectUnknownShapes {
		err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected unknown shape: "+reason)
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: ScopeConfidenceLow, Query: statement})
		return statement, args, 0, err
	}
	h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: reason + " (non-strict passthrough)", Confidence: ScopeConfidenceLow, Query: statement})
	return statement, args, 0, nil
}

func (h *ResourceScopeHook) rewriteUnsupported(ctx context.Context, statement, statementType string, args []any, coverage []string, childScoped int) (string, []any, int, error) {
	if statementType == "" {
		statementType = "UNKNOWN"
	}
	// An unsupported statement that names a ruled table (TRUNCATE pipelines,
	// COPY pipelines TO ..., LOCK TABLE pipelines) must not slip through in
	// strict mode just because its type is not SELECT/UPDATE/DELETE.
	mentionsRuled := h.statementMentionsRuledTable(statement)
	if h.compatibilityMode {
		decision := ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: "compatibility mode passthrough: statement type not scoped", Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement}
		if err := h.enforcePassthroughBudget(ctx, decision); err != nil {
			return statement, args, 0, err
		}
		h.emitAudit(ctx, decision)
		return statement, args, childScoped, nil
	}
	if h.rejectUnknownShapes || (h.strictMode && h.strictAllTables) || (h.strictMode && mentionsRuled) {
		err := scopeErr(ScopeDenyUnsupportedStmtType, fmt.Sprintf("resource scope rejected unsupported statement type %q", statementType))
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnsupportedStmtType, Reason: err.Error(), Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement})
		return statement, args, 0, err
	}
	h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: "statement type not scoped", Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement})
	return statement, args, childScoped, nil
}

func (h *ResourceScopeHook) statementMentionsRuledTable(statement string) bool {
	infos := buildTokenInfos(sqltoken.Tokenize(statement, fullSQLTokenizerConfig()))
	for _, info := range infos {
		if !isIdentifierToken(info.token) || info.token.Type == sqltoken.Literal {
			continue
		}
		name := normalizeNamePart(info.token.Text)
		for _, rule := range h.rules {
			if strings.EqualFold(name, rule.TablePart) {
				return true
			}
		}
	}
	return false
}

// directChildStatementRanges returns parenthesized statement ranges that are
// not nested inside another parenthesized statement, in source order. Each
// such child is rewritten exactly once by rewriteDirectChildren; deeper
// statements are handled by the child's own recursion.
func directChildStatementRanges(statement string, infos []tokenInfo) []statementSegment {
	type frame struct {
		innerStart int
		innerEnd   int
		isStmt     bool
		parent     int
	}
	var frames []frame
	var stack []int
	for _, info := range infos {
		if info.token.Type != sqltoken.Punctuation {
			continue
		}
		switch strings.TrimSpace(info.token.Text) {
		case "(":
			parent := -1
			if len(stack) > 0 {
				parent = stack[len(stack)-1]
			}
			frames = append(frames, frame{innerStart: info.end, innerEnd: -1, parent: parent})
			stack = append(stack, len(frames)-1)
		case ")":
			if len(stack) == 0 {
				continue
			}
			idx := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			frames[idx].innerEnd = info.start
			frames[idx].isStmt = isScopeStatementWord(firstWordFromSQL(statement[frames[idx].innerStart:info.start]))
		}
	}
	var ranges []statementSegment
	for i, fr := range frames {
		if !fr.isStmt || fr.innerEnd < 0 {
			continue
		}
		contained := false
		for p := fr.parent; p >= 0; p = frames[p].parent {
			if frames[p].isStmt {
				contained = true
				break
			}
		}
		_ = i
		if !contained {
			ranges = append(ranges, statementSegment{start: fr.innerStart, end: fr.innerEnd})
		}
	}
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].start < ranges[j].start })
	return ranges
}

// rewriteDirectChildren rewrites direct child statements right-to-left so
// offsets and positional argument positions stay valid. Ranges intersecting
// an excluded segment (for example an INSERT ... SELECT source, which is
// rewritten separately) are skipped.
func (h *ResourceScopeHook) rewriteDirectChildren(ctx context.Context, statement string, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState, exclude *statementSegment) (string, []any, int, error) {
	infos := buildTokenInfos(sqltoken.Tokenize(statement, fullSQLTokenizerConfig()))
	ranges := directChildStatementRanges(statement, infos)
	total := 0
	current := statement
	currentArgs := args
	for i := len(ranges) - 1; i >= 0; i-- {
		rg := ranges[i]
		if exclude != nil && rg.start >= exclude.start && rg.end <= exclude.end {
			continue
		}
		subPrefix := argPrefix + countQuestionMarksBefore(current, rg.start)
		rewritten, updatedArgs, scoped, err := h.rewriteStatement(ctx, current[rg.start:rg.end], currentArgs, subPrefix, inheritedCTEs, state)
		if err != nil {
			return statement, args, 0, err
		}
		current = current[:rg.start] + rewritten + current[rg.end:]
		currentArgs = updatedArgs
		total += scoped
	}
	return current, currentArgs, total, nil
}

func matchingParenIndex(infos []tokenInfo, openIdx int) int {
	depth := 0
	for i := openIdx; i < len(infos); i++ {
		if infos[i].token.Type != sqltoken.Punctuation {
			continue
		}
		switch strings.TrimSpace(infos[i].token.Text) {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func firstSignificantIndex(infos []tokenInfo) int {
	for i, info := range infos {
		if info.token.Type != sqltoken.Whitespace && info.token.Type != sqltoken.Comment {
			return i
		}
	}
	return -1
}

type tableRef struct {
	table        string // normalized, possibly schema-qualified
	tablePart    string // normalized last part
	qualified    bool
	aliasRaw     string // alias text as written (or table last part as written)
	aliasNorm    string
	origin       ScopeTableOrigin
	joinKind     string // base, comma, inner, left, right, full, cross
	hasOn        bool
	onCondStart  int
	onCondEnd    int
	usingJoin    bool
	naturalJoin  bool
	function     bool
	invalidAlias bool
	derived      bool
}

type tokenInfo struct {
	token sqltoken.Token
	start int
	end   int
	depth int
}

func buildTokenInfos(tokens []sqltoken.Token) []tokenInfo {
	infos := make([]tokenInfo, 0, len(tokens))
	depth := 0
	pos := 0
	for _, token := range tokens {
		if token.Type == sqltoken.Punctuation && len(token.Text) > 1 {
			// The tokenizer combines successive punctuation ("((", "),",
			// ">="); split it so paren/comma/dot checks see single chars.
			for offset, char := range token.Text {
				text := string(char)
				infos = append(infos, tokenInfo{
					token: sqltoken.Token{Type: sqltoken.Punctuation, Text: text},
					start: pos + offset,
					end:   pos + offset + len(text),
					depth: depth,
				})
				switch char {
				case '(':
					depth++
				case ')':
					if depth > 0 {
						depth--
					}
				}
			}
			pos += len(token.Text)
			continue
		}
		start := pos
		end := pos + len(token.Text)
		infos = append(infos, tokenInfo{token: token, start: start, end: end, depth: depth})
		for _, char := range token.Text {
			switch char {
			case '(':
				depth++
			case ')':
				if depth > 0 {
					depth--
				}
			}
		}
		pos = end
	}
	return infos
}

// isKeywordAt reports whether infos[i] is the given keyword, excluding
// qualified column references such as t.where or t.order.
func isKeywordAt(infos []tokenInfo, i int, word string) bool {
	if i < 0 || i >= len(infos) || !isWord(infos[i].token) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(infos[i].token.Text), word) {
		return false
	}
	prev := i - 1
	for prev >= 0 && (infos[prev].token.Type == sqltoken.Whitespace || infos[prev].token.Type == sqltoken.Comment) {
		prev--
	}
	if prev >= 0 && infos[prev].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[prev].token.Text) == "." {
		return false
	}
	return true
}

func wordAt(infos []tokenInfo, i int) string {
	if i < 0 || i >= len(infos) || !isWord(infos[i].token) {
		return ""
	}
	return strings.ToUpper(strings.TrimSpace(infos[i].token.Text))
}

func isClauseBoundaryWord(word string) bool {
	switch word {
	case "WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR",
		"HAVING", "WINDOW", "QUALIFY", "UNION", "EXCEPT", "INTERSECT",
		"INTERSECTION", "MINUS", "RETURNING", "CONNECT", "MODEL", "INTO":
		return true
	default:
		return false
	}
}

// parseJoinModifierAt checks for [NATURAL] [LEFT|RIGHT|FULL|INNER|CROSS]
// [OUTER] JOIN starting at i. It returns the join kind and the index just
// after JOIN. A bare LEFT( function call is not a join modifier.
func parseJoinModifierAt(infos []tokenInfo, i int) (kind string, natural bool, next int, ok bool) {
	j := i
	if isKeywordAt(infos, j, "NATURAL") {
		natural = true
		j = nextSignificantIndex(infos, j+1)
	}
	switch wordAt(infos, j) {
	case "LEFT":
		kind = "left"
		j = nextSignificantIndex(infos, j+1)
	case "RIGHT":
		kind = "right"
		j = nextSignificantIndex(infos, j+1)
	case "FULL":
		kind = "full"
		j = nextSignificantIndex(infos, j+1)
	case "INNER":
		kind = "inner"
		j = nextSignificantIndex(infos, j+1)
	case "CROSS":
		kind = "cross"
		j = nextSignificantIndex(infos, j+1)
	}
	if isKeywordAt(infos, j, "OUTER") {
		j = nextSignificantIndex(infos, j+1)
	}
	if kind == "" && !natural {
		return "", false, i, false
	}
	if !isKeywordAt(infos, j, "JOIN") {
		return "", false, i, false
	}
	if kind == "" {
		kind = "inner"
	}
	return kind, natural, j + 1, true
}

func isJoinStartAt(infos []tokenInfo, i int) bool {
	if isKeywordAt(infos, i, "JOIN") || isKeywordAt(infos, i, "STRAIGHT_JOIN") {
		return true
	}
	_, _, _, ok := parseJoinModifierAt(infos, i)
	return ok
}

// parseTableRefAt parses [schema.]table [AS] [alias] starting at idx. It
// also recognizes table functions name(...) alias, flagging them so strict
// mode can fail closed instead of treating the function name as a table.

// parseNamePartAt parses one identifier part as written in the query. The
// tokenizer surfaces double-quoted identifiers as Literal tokens and
// backtick/bracket quoting as punctuation around words, so all forms are
// recognized here. Single-quoted strings are not identifiers.
func parseNamePartAt(infos []tokenInfo, idx int) (raw string, next int, ok bool) {
	idx = nextSignificantIndex(infos, idx)
	if idx >= len(infos) {
		return "", idx, false
	}
	token := infos[idx].token
	switch token.Type {
	case sqltoken.Word, sqltoken.Identifier:
		return token.Text, idx + 1, true
	case sqltoken.Literal:
		if strings.HasPrefix(token.Text, "\"") {
			return token.Text, idx + 1, true
		}
		return "", idx, false
	case sqltoken.Punctuation:
		text := strings.TrimSpace(token.Text)
		if text == "`" || text == "[" {
			closer := "`"
			if text == "[" {
				closer = "]"
			}
			var sb strings.Builder
			for j := idx; j < len(infos); j++ {
				sb.WriteString(infos[j].token.Text)
				if j > idx && infos[j].token.Type == sqltoken.Punctuation &&
					strings.TrimSpace(infos[j].token.Text) == closer {
					return sb.String(), j + 1, true
				}
				if infos[j].token.Type == sqltoken.Semicolon {
					break
				}
			}
		}
	}
	return "", idx, false
}

// parseTableNameAt parses only [schema.]table, without alias or table
// function handling. INSERT uses it because '(' after the target name is
// the column list, not a function call.
func parseTableNameAt(infos []tokenInfo, idx int) (tableRef, int, bool) {
	idx = nextSignificantIndex(infos, idx)
	if idx >= len(infos) {
		return tableRef{}, idx, false
	}
	var parts []string
	var rawParts []string
	i := idx
	for i < len(infos) {
		raw, after, ok := parseNamePartAt(infos, i)
		if !ok {
			break
		}
		parts = append(parts, normalizeNamePart(raw))
		rawParts = append(rawParts, raw)
		next := nextSignificantIndex(infos, after)
		if next < len(infos) && infos[next].token.Type == sqltoken.Punctuation &&
			strings.TrimSpace(infos[next].token.Text) == "." {
			if _, _, partOk := parseNamePartAt(infos, next+1); partOk {
				i = next + 1
				continue
			}
		}
		i = next
		break
	}
	if len(parts) == 0 {
		return tableRef{}, idx, false
	}
	ref := tableRef{
		table:     strings.Join(parts, "."),
		tablePart: parts[len(parts)-1],
		qualified: len(parts) > 1,
		origin:    ScopeTableOriginBase,
		aliasRaw:  rawParts[len(rawParts)-1],
	}
	ref.aliasNorm = normalizeNamePart(ref.aliasRaw)
	return ref, i, true
}

func parseTableRefAt(infos []tokenInfo, idx int) (tableRef, int, bool) {
	ref, i, ok := parseTableNameAt(infos, idx)
	if !ok {
		return tableRef{}, idx, false
	}
	// Table function: name ( args ) [alias]
	if i < len(infos) && infos[i].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[i].token.Text) == "(" {
		ref.function = true
		ref.origin = ScopeTableOriginUnknown
		closeIdx := matchingParenIndex(infos, i)
		if closeIdx < 0 {
			return ref, len(infos), true
		}
		i = nextSignificantIndex(infos, closeIdx+1)
	}
	aliasRaw, next, invalid := parseAliasAt(infos, i)
	if aliasRaw != "" {
		ref.aliasRaw = aliasRaw
		i = next
	}
	ref.invalidAlias = invalid
	ref.aliasNorm = normalizeNamePart(ref.aliasRaw)
	return ref, i, true
}

func parseAliasAt(infos []tokenInfo, idx int) (alias string, next int, invalid bool) {
	idx = nextSignificantIndex(infos, idx)
	if idx >= len(infos) {
		return "", idx, false
	}
	if isKeywordAt(infos, idx, "AS") {
		nameIdx := nextSignificantIndex(infos, idx+1)
		if raw, after, ok := parseNamePartAt(infos, nameIdx); ok {
			return raw, after, false
		}
		if nameIdx < len(infos) && infos[nameIdx].token.Type == sqltoken.Literal {
			// Single-quoted string alias: cannot be used as a qualifier.
			return infos[nameIdx].token.Text, nameIdx + 1, true
		}
		return "", idx, false
	}
	if infos[idx].token.Type == sqltoken.Word && isReservedAliasBoundary(infos[idx].token.Text) {
		return "", idx, false
	}
	if raw, after, ok := parseNamePartAt(infos, idx); ok {
		return raw, after, false
	}
	if infos[idx].token.Type == sqltoken.Literal {
		return infos[idx].token.Text, idx + 1, true
	}
	return "", idx, false
}

func isReservedAliasBoundary(word string) bool {
	switch strings.ToUpper(strings.TrimSpace(word)) {
	case "ON", "USING", "WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH",
		"JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "OUTER",
		"UNION", "EXCEPT", "INTERSECT", "INTERSECTION", "MINUS", "SET", "FROM",
		"RETURNING", "HAVING", "WINDOW", "QUALIFY", "FOR", "WHEN", "INTO",
		"VALUES", "TABLESAMPLE", "PIVOT", "UNPIVOT", "CONNECT", "START",
		"MODEL", "LATERAL", "ONLY", "STRAIGHT_JOIN", "PARTITION", "SUBPARTITION":
		return true
	default:
		return false
	}
}

// parseFromChain parses a comma/join table chain starting at startIdx (the
// first table) at the given paren depth, stopping at a clause boundary. It
// scopes every comma-join table, not just the first, and records each
// join's ON condition span so outer-join predicates can be placed there.
// extraBoundary words (for example SET for UPDATE, WHEN for MERGE) also end
// the chain and ON conditions.
func (h *ResourceScopeHook) parseFromChain(statement string, infos []tokenInfo, startIdx, baseDepth int, cteNames map[string]struct{}, initialKind string, extraBoundary map[string]bool) (refs []tableRef, unknown bool, nextIdx int) {
	expectTable := true
	pendingKind := initialKind
	if pendingKind == "" {
		pendingKind = "base"
	}
	pendingNatural := false
	i := startIdx
	for i < len(infos) {
		info := infos[i]
		if info.depth < baseDepth {
			break
		}
		if info.token.Type == sqltoken.Whitespace || info.token.Type == sqltoken.Comment {
			i++
			continue
		}
		if info.depth > baseDepth {
			i++
			continue
		}
		if info.token.Type == sqltoken.Semicolon {
			break
		}
		if expectTable {
			if isWord(info.token) {
				word := wordAt(infos, i)
				if isClauseBoundaryWord(word) || extraBoundary[word] || word == "JOIN" || word == "ON" || word == "USING" {
					unknown = true
					break
				}
			}
			if isKeywordAt(infos, i, "LATERAL") || isKeywordAt(infos, i, "ONLY") {
				i = nextSignificantIndex(infos, i+1)
				continue
			}
			var ref tableRef
			var ok bool
			if info.token.Type == sqltoken.Punctuation && strings.TrimSpace(info.token.Text) == "(" {
				var appended bool
				ref, i, appended, unknown = h.parseParenthesizedTableRef(statement, infos, i, baseDepth, cteNames, pendingKind, &refs, unknown)
				if appended {
					// Parenthesized join expression already appended its refs;
					// the last ref carries any following ON clause.
					ref = refs[len(refs)-1]
					refs = refs[:len(refs)-1]
				} else if ref.origin == "" {
					unknown = true
					break
				}
			} else {
				ref, i, ok = parseTableRefAt(infos, i)
				if !ok {
					unknown = true
					break
				}
				if ref.function {
					unknown = true
				}
				if ref.origin == ScopeTableOriginBase && !ref.qualified && isCTEName(ref.tablePart, cteNames) {
					ref.origin = ScopeTableOriginCTE
				}
			}
			if ref.joinKind == "" {
				ref.joinKind = pendingKind
			}
			ref.naturalJoin = ref.naturalJoin || pendingNatural
			pendingNatural = false
			refs = append(refs, ref)
			expectTable = false

			// Post-table ON / USING clause.
			j := nextSignificantIndex(infos, i)
			if j < len(infos) && infos[j].depth == baseDepth && isKeywordAt(infos, j, "ON") {
				condStart := infos[j].end
				condEnd, boundaryIdx := scanOnConditionEnd(statement, infos, j+1, baseDepth, extraBoundary)
				refs[len(refs)-1].hasOn = true
				refs[len(refs)-1].onCondStart = condStart
				refs[len(refs)-1].onCondEnd = condEnd
				i = boundaryIdx
				continue
			}
			if j < len(infos) && infos[j].depth == baseDepth && isKeywordAt(infos, j, "USING") {
				after := nextSignificantIndex(infos, j+1)
				if after < len(infos) && infos[after].token.Type == sqltoken.Punctuation &&
					strings.TrimSpace(infos[after].token.Text) == "(" {
					refs[len(refs)-1].usingJoin = true
					closeIdx := matchingParenIndex(infos, after)
					if closeIdx < 0 {
						unknown = true
						i = len(infos)
					} else {
						i = closeIdx + 1
					}
					continue
				}
			}
			i = j
			continue
		}

		// Between table refs.
		if info.token.Type == sqltoken.Punctuation && strings.TrimSpace(info.token.Text) == "," {
			pendingKind = "comma"
			expectTable = true
			i++
			continue
		}
		if isKeywordAt(infos, i, "JOIN") || isKeywordAt(infos, i, "STRAIGHT_JOIN") {
			pendingKind = "inner"
			expectTable = true
			i++
			continue
		}
		if kind, natural, next, ok := parseJoinModifierAt(infos, i); ok {
			pendingKind = kind
			pendingNatural = natural
			expectTable = true
			i = next
			continue
		}
		if isWord(info.token) {
			word := wordAt(infos, i)
			if isClauseBoundaryWord(word) || extraBoundary[word] || word == "FROM" || word == "USING" {
				break
			}
			if word == "TABLESAMPLE" || word == "PIVOT" || word == "UNPIVOT" || word == "PARTITION" || word == "SUBPARTITION" {
				unknown = true
				i++
				continue
			}
		}
		i++
	}
	return refs, unknown, i
}

// parseParenthesizedTableRef handles FROM (SELECT ...) alias (derived),
// FROM (VALUES ...) alias (unknown shape), and FROM (a JOIN b ON ...) /
// FROM (a, b) parenthesized table expressions, whose inner refs are
// appended to refs directly (appended=true in that case, with the caller
// re-attaching the last ref for ON handling). A zero ref with
// appended=false means the parenthesized form was not recognized.
func (h *ResourceScopeHook) parseParenthesizedTableRef(statement string, infos []tokenInfo, openIdx, baseDepth int, cteNames map[string]struct{}, pendingKind string, refs *[]tableRef, unknown bool) (tableRef, int, bool, bool) {
	closeIdx := matchingParenIndex(infos, openIdx)
	if closeIdx < 0 {
		return tableRef{}, len(infos), false, true
	}
	innerStart := nextSignificantIndex(infos, openIdx+1)
	innerWord := wordAt(infos, innerStart)
	after := nextSignificantIndex(infos, closeIdx+1)
	if innerWord == "SELECT" || innerWord == "WITH" || innerWord == "TABLE" {
		// Derived table: scoped by the nested statement rewrite.
		ref := tableRef{origin: ScopeTableOriginUnknown, joinKind: pendingKind, derived: true}
		// Mark derived via a sentinel table name that cannot match a rule;
		// origin unknown + derived flag is encoded by table == "".
		ref.table = ""
		aliasRaw, next, invalid := parseAliasAt(infos, after)
		if aliasRaw != "" {
			ref.aliasRaw = aliasRaw
			ref.aliasNorm = normalizeNamePart(aliasRaw)
			ref.invalidAlias = invalid
			after = next
		}
		// Column alias list: derived AS d (a, b)
		if after < len(infos) && infos[after].token.Type == sqltoken.Punctuation &&
			strings.TrimSpace(infos[after].token.Text) == "(" {
			if closeAlias := matchingParenIndex(infos, after); closeAlias >= 0 {
				after = closeAlias + 1
			}
		}
		return ref, after, false, unknown
	}
	if innerWord == "VALUES" {
		aliasRaw, next, _ := parseAliasAt(infos, after)
		ref := tableRef{origin: ScopeTableOriginUnknown, joinKind: pendingKind, aliasRaw: aliasRaw}
		if aliasRaw != "" {
			after = next
		}
		return ref, after, false, true
	}
	// Parenthesized table expression: (a JOIN b ON ...), (a, b), (a)
	innerRefs, innerUnknown, _ := h.parseFromChain(statement, infos, innerStart, baseDepth+1, cteNames, pendingKind, nil)
	unknown = unknown || innerUnknown
	if len(innerRefs) == 0 {
		return tableRef{}, after, false, true
	}
	if pendingKind == "left" || pendingKind == "right" || pendingKind == "full" {
		if len(innerRefs) > 1 {
			// Outer join of a join expression: predicate placement for the
			// inner tables cannot be derived safely here.
			unknown = true
		}
	}
	aliasRaw, next, _ := parseAliasAt(infos, after)
	if aliasRaw != "" {
		if len(innerRefs) == 1 {
			innerRefs[0].aliasRaw = aliasRaw
			innerRefs[0].aliasNorm = normalizeNamePart(aliasRaw)
		} else {
			unknown = true
		}
		after = next
	}
	*refs = append(*refs, innerRefs...)
	return tableRef{}, after, true, unknown
}

// scanOnConditionEnd finds where a join ON condition ends: the next comma,
// join, clause boundary, or end of statement at the same paren depth.
func scanOnConditionEnd(statement string, infos []tokenInfo, startIdx, baseDepth int, extraBoundary map[string]bool) (condEnd int, boundaryIdx int) {
	caseDepth := 0
	for i := startIdx; i < len(infos); i++ {
		info := infos[i]
		if info.depth < baseDepth {
			return info.start, i
		}
		if info.depth > baseDepth {
			continue
		}
		if info.token.Type == sqltoken.Semicolon {
			return info.start, i
		}
		if info.token.Type == sqltoken.Punctuation && strings.TrimSpace(info.token.Text) == "," {
			return info.start, i
		}
		if isJoinStartAt(infos, i) {
			return info.start, i
		}
		if isWord(info.token) {
			word := wordAt(infos, i)
			if word == "CASE" {
				caseDepth++
				continue
			}
			if word == "END" && caseDepth > 0 {
				caseDepth--
				continue
			}
			if caseDepth == 0 && (isClauseBoundaryWord(word) || extraBoundary[word]) {
				return info.start, i
			}
			if word == "USING" {
				after := nextSignificantIndex(infos, i+1)
				if after >= len(infos) || infos[after].token.Type != sqltoken.Punctuation ||
					strings.TrimSpace(infos[after].token.Text) != "(" {
					return info.start, i
				}
			}
		}
	}
	return len(statement), len(infos)
}

// collectStatementRefs returns table refs for SELECT/UPDATE/DELETE/MERGE.
// For MERGE it also returns the ON condition span.
func (h *ResourceScopeHook) collectStatementRefs(statement, statementType string, infos []tokenInfo, cteNames map[string]struct{}) (refs []tableRef, unknown bool, unknownReason string, mergeOnStart, mergeOnEnd int) {
	mergeOnStart, mergeOnEnd = -1, -1
	switch statementType {
	case "SELECT":
		for i, info := range infos {
			if info.depth == 0 && isKeywordAt(infos, i, "INTO") {
				unknown = true
				unknownReason = "SELECT INTO is not scoped"
				break
			}
		}
		fromIdx := findTopLevelKeyword(infos, "FROM", 0)
		if fromIdx < 0 {
			return nil, unknown, unknownReason, -1, -1
		}
		refs, chainUnknown, _ := h.parseFromChain(statement, infos, fromIdx+1, 0, cteNames, "base", nil)
		return refs, unknown || chainUnknown, unknownReason, -1, -1
	case "UPDATE":
		updateIdx := findTopLevelKeyword(infos, "UPDATE", 0)
		if updateIdx < 0 {
			return nil, true, "UPDATE without target", -1, -1
		}
		// Target plus optional MySQL-style join chain, ending at SET.
		refs, unknown, nextIdx := h.parseFromChain(statement, infos, updateIdx+1, 0, cteNames, "base", map[string]bool{"SET": true})
		// PostgreSQL-style FROM clause after SET assignments.
		if fromIdx := findTopLevelKeyword(infos, "FROM", nextIdx); fromIdx >= 0 {
			fromRefs, fromUnknown, _ := h.parseFromChain(statement, infos, fromIdx+1, 0, cteNames, "comma", nil)
			refs = append(refs, fromRefs...)
			unknown = unknown || fromUnknown
		}
		return refs, unknown, unknownReason, -1, -1
	case "DELETE":
		fromIdx := findTopLevelKeyword(infos, "FROM", 0)
		if fromIdx < 0 {
			return nil, true, "DELETE without FROM", -1, -1
		}
		refs, unknown, nextIdx := h.parseFromChain(statement, infos, fromIdx+1, 0, cteNames, "base", nil)
		if nextIdx < len(infos) && isKeywordAt(infos, nextIdx, "USING") {
			usingRefs, usingUnknown, _ := h.parseFromChain(statement, infos, nextIdx+1, 0, cteNames, "comma", nil)
			refs = append(refs, usingRefs...)
			unknown = unknown || usingUnknown
		}
		return refs, unknown, unknownReason, -1, -1
	case "MERGE":
		return h.collectMergeRefs(statement, infos, cteNames)
	default:
		return nil, true, "unsupported statement", -1, -1
	}
}

func (h *ResourceScopeHook) collectMergeRefs(statement string, infos []tokenInfo, cteNames map[string]struct{}) (refs []tableRef, unknown bool, unknownReason string, mergeOnStart, mergeOnEnd int) {
	mergeOnStart, mergeOnEnd = -1, -1
	mergeIdx := findTopLevelKeyword(infos, "MERGE", 0)
	if mergeIdx < 0 {
		return nil, true, "MERGE without target", -1, -1
	}
	targetIdx := nextSignificantIndex(infos, mergeIdx+1)
	if isKeywordAt(infos, targetIdx, "INTO") {
		targetIdx = nextSignificantIndex(infos, targetIdx+1)
	}
	if isKeywordAt(infos, targetIdx, "ONLY") {
		targetIdx = nextSignificantIndex(infos, targetIdx+1)
	}
	target, nextIdx, ok := parseTableRefAt(infos, targetIdx)
	if !ok {
		return nil, true, "MERGE target not recognized", -1, -1
	}
	target.joinKind = "base"
	if !target.qualified && isCTEName(target.tablePart, cteNames) {
		target.origin = ScopeTableOriginCTE
	}
	refs = append(refs, target)

	usingIdx := findTopLevelKeyword(infos, "USING", nextIdx)
	if usingIdx < 0 {
		return refs, true, "MERGE without USING", -1, -1
	}
	sourceIdx := nextSignificantIndex(infos, usingIdx+1)
	if sourceIdx < len(infos) && infos[sourceIdx].token.Type == sqltoken.Punctuation &&
		strings.TrimSpace(infos[sourceIdx].token.Text) == "(" {
		// USING (SELECT ...) s: scoped by nested rewrite; no direct ref.
		closeIdx := matchingParenIndex(infos, sourceIdx)
		if closeIdx < 0 {
			return refs, true, "MERGE USING subquery unbalanced", -1, -1
		}
		_, after, _ := parseAliasAt(infos, closeIdx+1)
		nextIdx = after
	} else {
		source, after, ok := parseTableRefAt(infos, sourceIdx)
		if !ok {
			return refs, true, "MERGE USING source not recognized", -1, -1
		}
		source.joinKind = "inner"
		if source.function {
			unknown = true
		}
		if source.origin == ScopeTableOriginBase && !source.qualified && isCTEName(source.tablePart, cteNames) {
			source.origin = ScopeTableOriginCTE
		}
		refs = append(refs, source)
		nextIdx = after
		if nextIdx < len(infos) && isJoinStartAt(infos, nextSignificantIndex(infos, nextIdx)) {
			unknown = true
			unknownReason = "MERGE USING join chain is not scoped"
		}
	}
	onIdx := findTopLevelKeyword(infos, "ON", nextIdx)
	if onIdx < 0 {
		return refs, unknown, unknownReason, -1, -1
	}
	mergeOnStart = infos[onIdx].end
	mergeOnEnd, _ = scanOnConditionEnd(statement, infos, onIdx+1, 0, map[string]bool{"WHEN": true, "OUTPUT": true})
	return refs, unknown, unknownReason, mergeOnStart, mergeOnEnd
}

func findTopLevelKeyword(infos []tokenInfo, word string, start int) int {
	for i := start; i < len(infos); i++ {
		if infos[i].depth == 0 && isKeywordAt(infos, i, word) {
			return i
		}
	}
	return -1
}

type ruleMatchStatus int

const (
	matchNone ruleMatchStatus = iota
	matchExact
	matchAmbiguous
)

// matchRule resolves a table reference to a scope rule.
//
// Schema semantics (fail-closed in strict mode): a rule matches exactly only
// when qualification agrees — rule "orders" matches FROM orders, rule
// "tenant.orders" matches FROM tenant.orders. A reference whose table part
// matches a rule but whose qualification is missing or different in a way
// that could still resolve to the ruled table (FROM other_schema.orders
// against rule "orders", FROM orders against rule "tenant.orders", quoted
// case differences) is ambiguous: strict mode rejects it, non-strict mode
// scopes it with that rule (an extra tenant predicate is safe; silently
// passing it through would not be). Two differently-qualified names
// (tenant.orders vs archive.orders) are definitely different tables and do
// not match.
func (h *ResourceScopeHook) matchRule(ref tableRef) (compiledScopeRule, ruleMatchStatus) {
	if ref.origin != ScopeTableOriginBase || ref.table == "" {
		return compiledScopeRule{}, matchNone
	}
	if rule, ok := h.rules[ref.table]; ok {
		return rule, matchExact
	}
	var candidates []compiledScopeRule
	for _, rule := range h.rules {
		if !strings.EqualFold(rule.TablePart, ref.tablePart) {
			continue
		}
		if rule.Qualified && ref.qualified {
			// Both qualified but the full names differ (exact match was
			// checked above): definitely a different table, unless only
			// quoting/case differs.
			if strings.EqualFold(rule.TableKey, ref.table) {
				candidates = append(candidates, rule)
			}
			continue
		}
		candidates = append(candidates, rule)
	}
	if len(candidates) == 0 {
		return compiledScopeRule{}, matchNone
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].TableKey < candidates[j].TableKey })
	return candidates[0], matchAmbiguous
}

func (h *ResourceScopeHook) buildPredicate(ctx context.Context, rule compiledScopeRule, ref tableRef, alloc func(value any) (string, error), state *rewriteState) (string, []any, error) {
	qualifier, err := quoteQualifier(ctx, ref.aliasRaw)
	if err != nil {
		return "", nil, err
	}
	predicate := rule.Predicate
	if predicate == "" {
		predicate = qualifier + "." + rule.ColumnEmit + " = {{param}}"
	} else if rule.HasAliasToken {
		predicate = strings.ReplaceAll(predicate, "{{alias}}", qualifier)
	}
	paramCount := rule.ParamCount
	if rule.Predicate == "" {
		paramCount = 1
	}
	if paramCount == 0 {
		return predicate, nil, nil
	}
	params, err := h.resolveRuleParams(ctx, rule, paramCount, state)
	if err != nil {
		return "", nil, err
	}
	for _, value := range params {
		placeholder, err := alloc(value)
		if err != nil {
			return "", nil, err
		}
		predicate = strings.Replace(predicate, "{{param}}", placeholder, 1)
	}
	return predicate, params, nil
}

func (h *ResourceScopeHook) resolveRuleParams(ctx context.Context, rule compiledScopeRule, paramCount int, state *rewriteState) ([]any, error) {
	// Resolve once per rule per query so every predicate/verification in
	// the statement uses the same scope value even if the resolver is
	// stateful.
	cacheKey := rule.TableKey + "|" + strconv.Itoa(paramCount)
	if state != nil {
		if cached, ok := state.resolved[cacheKey]; ok {
			return append([]any(nil), cached...), nil
		}
	}
	resolver := rule.ResolveArgs
	if resolver == nil {
		resolver = h.defaultResolver
	}
	if resolver == nil {
		return nil, scopeErr(ScopeDenyResolverRequired, fmt.Sprintf("resource scope rule for table %q requires a resolver", rule.TableRaw))
	}
	params, err := resolver(ctx)
	if err != nil {
		if _, ok := err.(*ScopeError); ok {
			return nil, err
		}
		return nil, scopeErr(ScopeDenyResolverFailed, err.Error())
	}
	if len(params) == 1 && paramCount > 1 {
		clone := make([]any, paramCount)
		for i := range clone {
			clone[i] = params[0]
		}
		params = clone
	}
	if len(params) != paramCount {
		return nil, scopeErr(ScopeDenyParamMismatch, fmt.Sprintf("resource scope rule for table %q expects %d params, got %d", rule.TableRaw, paramCount, len(params)))
	}
	if state != nil {
		if state.resolved == nil {
			state.resolved = make(map[string][]any)
		}
		state.resolved[cacheKey] = append([]any(nil), params...)
	}
	return params, nil
}

// scopeValueForRule resolves the single scope value for a column rule, used
// to verify INSERT/UPDATE assignments to the tenant column.
func (h *ResourceScopeHook) scopeValueForRule(ctx context.Context, rule compiledScopeRule, state *rewriteState) (any, error) {
	params, err := h.resolveRuleParams(ctx, rule, 1, state)
	if err != nil {
		return nil, err
	}
	return params[0], nil
}

type textEdit struct {
	start     int
	end       int
	argPos    int // original offset where new placeholders sit, for ? arg order
	text      string
	addedArgs []any
}

// applyEdits applies non-overlapping edits right-to-left, merging positional
// arguments at the position their placeholders occupy in the final query.
func applyEdits(ctx context.Context, statement string, args []any, argPrefix int, edits []textEdit) (string, []any) {
	sort.Slice(edits, func(i, j int) bool { return edits[i].start > edits[j].start })
	current := statement
	currentArgs := args
	for _, edit := range edits {
		current = current[:edit.start] + edit.text + current[edit.end:]
		if len(edit.addedArgs) > 0 {
			currentArgs = mergeArgsForInsertion(ctx, statement, currentArgs, edit.addedArgs, edit.argPos, argPrefix)
		}
	}
	return current, currentArgs
}

func (h *ResourceScopeHook) rewriteOwnLevel(ctx context.Context, statement, statementType string, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState, childScoped int) (string, []any, int, error) {
	infos := buildTokenInfos(sqltoken.Tokenize(statement, fullSQLTokenizerConfig()))
	coverage := collectCoverage(statement, infos)
	refs, unknownShape, unknownReason, mergeOnStart, mergeOnEnd := h.collectStatementRefs(statement, statementType, infos, inheritedCTEs)
	lineage := refsToLineage(refs)
	confidence := evaluateStatementConfidence(statementType, unknownShape, refs, coverage)

	if unknownShape {
		if h.compatibilityMode && confidence == ScopeConfidenceLow {
			decision := ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: "compatibility mode passthrough: low-confidence shape", Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement}
			if err := h.enforcePassthroughBudget(ctx, decision); err != nil {
				return statement, args, 0, err
			}
			h.emitAudit(ctx, decision)
			return statement, args, childScoped, nil
		}
		if h.strictMode || h.rejectUnknownShapes || h.strictAllTables {
			reason := unknownReason
			if reason == "" {
				reason = fmt.Sprintf("unknown %s shape", statementType)
			}
			err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected "+reason)
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, 0, err
		}
	}
	if len(refs) == 0 {
		if childScoped > 0 {
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionScoped, StatementType: statementType, Reason: "scoped by nested statements", Confidence: confidence, Coverage: coverage, Query: statement})
			return statement, args, childScoped, nil
		}
		if h.compatibilityMode && confidence == ScopeConfidenceLow {
			decision := ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: "compatibility mode passthrough: low-confidence shape", Confidence: confidence, Coverage: coverage, Query: statement}
			if err := h.enforcePassthroughBudget(ctx, decision); err != nil {
				return statement, args, 0, err
			}
			h.emitAudit(ctx, decision)
			return statement, args, 0, nil
		}
		if h.strictMode || h.rejectUnknownShapes {
			err := scopeErr(ScopeDenyUnscopedStatement, "resource scope rejected statement with no table refs")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnscopedStatement, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Query: statement})
			return statement, args, 0, err
		}
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: "no table refs discovered", Confidence: confidence, Coverage: coverage, Query: statement})
		return statement, args, 0, nil
	}
	if statementType == "MERGE" && mergeOnStart < 0 {
		if h.compatibilityMode {
			decision := ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: "compatibility mode passthrough: MERGE without ON clause", Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement}
			if err := h.enforcePassthroughBudget(ctx, decision); err != nil {
				return statement, args, 0, err
			}
			h.emitAudit(ctx, decision)
			return statement, args, childScoped, nil
		}
		err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected MERGE without ON clause")
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
		return statement, args, 0, err
	}

	alloc := newPlaceholderAllocator(ctx, statement, len(args), state)
	type predGroup struct {
		predicates []string
		addedArgs  []any
	}
	whereGroup := &predGroup{}
	onGroups := make(map[int]*predGroup)
	var onGroupOrder []int
	appliedRules := make([]string, 0, len(refs))
	aliasRules := make(map[string]compiledScopeRule)
	var targetRule *compiledScopeRule
	added := 0

	// FULL JOIN preserves unmatched rows from both sides: an ON predicate
	// cannot filter them and a WHERE predicate changes the join semantics,
	// so strict mode fails closed when any ruled table participates.
	hasFullJoin := false
	for _, ref := range refs {
		if ref.joinKind == "full" {
			hasFullJoin = true
		}
	}

	for refIdx, ref := range refs {
		if ref.origin == ScopeTableOriginCTE || ref.derived {
			continue
		}
		// A RIGHT JOIN makes every preceding table nullable. A ruled
		// preceding table whose predicate would land in WHERE would filter
		// preserved right-side rows, changing semantics; strict mode fails
		// closed. (Preceding tables already scoped in a LEFT JOIN ON clause
		// cannot leak cross-tenant rows into the right join.)
		if ref.joinKind == "right" && h.strictMode && statementType != "MERGE" {
			for _, prior := range refs[:refIdx] {
				if prior.joinKind == "left" && prior.hasOn {
					continue
				}
				if _, priorStatus := h.matchRule(prior); priorStatus != matchNone {
					err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected RIGHT JOIN with a ruled nullable-side table in strict mode; rewrite as LEFT JOIN with the ruled table on the right")
					h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
					return statement, args, 0, err
				}
			}
		}
		rule, status := h.matchRule(ref)
		if status == matchNone {
			if h.strictAllTables && ref.origin == ScopeTableOriginBase {
				err := scopeErr(ScopeDenyMissingRule, fmt.Sprintf("resource scope rule missing for table %q", ref.table))
				h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyMissingRule, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
				return statement, args, 0, err
			}
			continue
		}
		if rule.Invalid != "" {
			err := scopeErr(ScopeDenyInvalidRule, rule.Invalid)
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyInvalidRule, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, 0, err
		}
		if status == matchAmbiguous && h.strictMode {
			err := scopeErr(ScopeDenyUnknownShape, fmt.Sprintf(
				"resource scope rejected ambiguous table reference %q for rule %q in strict mode; qualify the reference or the rule to match exactly",
				ref.table, rule.TableKey))
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, 0, err
		}
		if ref.invalidAlias {
			err := scopeErr(ScopeDenyUnknownShape, fmt.Sprintf("resource scope cannot safely qualify predicate for table %q with its alias", ref.table))
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, 0, err
		}
		if hasFullJoin && h.strictMode {
			err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected FULL JOIN involving a ruled table in strict mode; scope cannot be placed in ON without leaking preserved rows")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, 0, err
		}
		// A RIGHT JOIN makes every preceding table nullable. A ruled
		// preceding table whose predicate would land in WHERE would filter
		// preserved right-side rows, changing semantics; strict mode fails
		// closed. (Preceding tables already scoped in a LEFT JOIN ON clause
		// cannot leak cross-tenant rows into the right join.)
		if ref.joinKind == "right" && h.strictMode {
			for _, prior := range refs[:refIdx] {
				if prior.joinKind == "left" && prior.hasOn {
					continue
				}
				if _, priorStatus := h.matchRule(prior); priorStatus != matchNone {
					err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected RIGHT JOIN with a ruled nullable-side table in strict mode; rewrite as LEFT JOIN with the ruled table on the right")
					h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
					return statement, args, 0, err
				}
			}
		}

		predicate, params, err := h.buildPredicate(ctx, rule, ref, alloc, state)
		if err != nil {
			se, _ := err.(*ScopeError)
			decision := ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement}
			if se != nil {
				decision.ReasonCode = se.Code
			}
			h.emitAudit(ctx, decision)
			return statement, args, 0, err
		}
		if predicate == "" {
			err := scopeErr(ScopeDenyUnscopedStatement, fmt.Sprintf("resource scope generated empty predicate for table %q", ref.table))
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnscopedStatement, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, 0, err
		}

		// Placement: a LEFT JOINed ruled table is scoped in its ON clause,
		// not WHERE — WHERE would both change outer-join semantics and,
		// combined with OR conditions, risk leaking. Everything else
		// (base, comma, inner, cross, right-side of RIGHT JOIN, MERGE ON)
		// is scoped in WHERE / MERGE ON.
		group := whereGroup
		if statementType == "MERGE" {
			group = onGroups[mergeOnEnd]
			if group == nil {
				group = &predGroup{}
				onGroups[mergeOnEnd] = group
				onGroupOrder = append(onGroupOrder, mergeOnEnd)
			}
		} else if ref.joinKind == "left" {
			if ref.hasOn {
				group = onGroups[ref.onCondEnd]
				if group == nil {
					group = &predGroup{}
					onGroups[ref.onCondEnd] = group
					onGroupOrder = append(onGroupOrder, ref.onCondEnd)
				}
			} else if h.strictMode {
				err := scopeErr(ScopeDenyUnknownShape, fmt.Sprintf(
					"resource scope rejected LEFT JOIN of ruled table %q without an ON clause (USING/NATURAL) in strict mode; use ON so the scope predicate can be placed there", ref.table))
				h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
				return statement, args, 0, err
			}
			// Non-strict LEFT JOIN ... USING/NATURAL falls back to WHERE:
			// isolation is preserved, outer-join semantics are not
			// (documented).
		}
		group.predicates = append(group.predicates, predicate)
		if !state.named {
			group.addedArgs = append(group.addedArgs, params...)
		}
		appliedRules = append(appliedRules, rule.TableKey)
		aliasRules[ref.aliasNorm] = rule
		if refIdx == 0 && (statementType == "UPDATE" || statementType == "MERGE") {
			ruleCopy := rule
			targetRule = &ruleCopy
		}
		added++
	}

	// Tenant-column overwrite check: UPDATE ... SET tenant_id = <other>
	// would move scoped rows to another tenant even with a WHERE predicate.
	if statementType == "UPDATE" || statementType == "MERGE" {
		if err := h.checkSetAssignments(ctx, statement, infos, statementType, aliasRules, targetRule, args, argPrefix, state); err != nil {
			se, _ := err.(*ScopeError)
			decision := ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement}
			if se != nil {
				decision.ReasonCode = se.Code
			}
			h.emitAudit(ctx, decision)
			return statement, args, 0, err
		}
	}

	if added == 0 {
		if childScoped > 0 || allRefsExempt(refs) {
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionScoped, StatementType: statementType, Reason: "no direct base-table predicates at this level; scoped by nested statements", Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, childScoped, nil
		}
		if h.strictMode {
			err := scopeErr(ScopeDenyUnscopedStatement, "resource scope rejected unscoped statement")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnscopedStatement, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, 0, err
		}
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: statementType, Reason: "no matching rules for discovered tables", Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
		return statement, args, childScoped, nil
	}

	var edits []textEdit
	// ON-clause groups: parenthesize the existing condition before ANDing
	// the scope predicates, so ON a OR b cannot leak past the scope.
	for _, condEnd := range onGroupOrder {
		group := onGroups[condEnd]
		var condStart int
		if statementType == "MERGE" {
			condStart = mergeOnStart
		} else {
			for _, ref := range refs {
				if ref.hasOn && ref.onCondEnd == condEnd {
					condStart = ref.onCondStart
					break
				}
			}
		}
		cond := strings.TrimSpace(statement[condStart:condEnd])
		if cond == "" {
			err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected empty ON condition")
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
			return statement, args, 0, err
		}
		edits = append(edits, textEdit{
			start:     condStart,
			end:       condEnd,
			argPos:    condEnd,
			text:      " (" + cond + ") AND (" + strings.Join(group.predicates, " AND ") + ") ",
			addedArgs: group.addedArgs,
		})
	}
	if len(whereGroup.predicates) > 0 {
		wherePos, whereCondStart, insertionPos := clausePositions(statementType, infos, len(statement))
		joined := strings.Join(whereGroup.predicates, " AND ")
		if wherePos >= 0 {
			// Parenthesize the existing WHERE condition: WHERE a OR b AND
			// (scope) would otherwise scope only the b branch.
			cond := strings.TrimSpace(statement[whereCondStart:insertionPos])
			if cond == "" {
				err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected empty WHERE condition")
				h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: statementType, ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), Query: statement})
				return statement, args, 0, err
			}
			edits = append(edits, textEdit{
				start:     whereCondStart,
				end:       insertionPos,
				argPos:    insertionPos,
				text:      " (" + cond + ") AND (" + joined + ") ",
				addedArgs: whereGroup.addedArgs,
			})
		} else {
			edits = append(edits, textEdit{
				start:     insertionPos,
				end:       insertionPos,
				argPos:    insertionPos,
				text:      " WHERE (" + joined + ") ",
				addedArgs: whereGroup.addedArgs,
			})
		}
	}

	rewritten, updatedArgs := applyEdits(ctx, statement, args, argPrefix, edits)
	h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionScoped, StatementType: statementType, Confidence: confidence, Coverage: coverage, Lineage: lineage, MatchedTables: tableNames(refs), AppliedRules: appliedRules, AddedPredicate: added, Query: rewritten})
	return rewritten, updatedArgs, childScoped + added, nil
}

func allRefsExempt(refs []tableRef) bool {
	for _, ref := range refs {
		if ref.origin == ScopeTableOriginBase {
			return false
		}
	}
	return len(refs) > 0
}

func tableNames(refs []tableRef) []string {
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		if ref.table == "" {
			continue
		}
		out = append(out, ref.table)
	}
	return out
}

func refsToLineage(refs []tableRef) []ScopeLineage {
	if len(refs) == 0 {
		return nil
	}
	out := make([]ScopeLineage, 0, len(refs))
	for _, ref := range refs {
		origin := ref.origin
		if origin == "" {
			origin = ScopeTableOriginUnknown
		}
		out = append(out, ScopeLineage{Table: ref.table, Alias: ref.aliasRaw, Origin: origin})
	}
	return out
}

// clausePositions locates the top-level WHERE keyword and the position
// where a WHERE clause (or its AND extension) must be inserted: before
// GROUP/ORDER/LIMIT/... and before a trailing semicolon.
func clausePositions(statementType string, infos []tokenInfo, fallbackEnd int) (wherePos, whereCondStart, insertionPos int) {
	wherePos, whereCondStart, insertionPos = -1, -1, fallbackEnd
	for i, info := range infos {
		if info.depth != 0 {
			continue
		}
		if info.token.Type == sqltoken.Semicolon && info.start < insertionPos {
			insertionPos = info.start
			continue
		}
		if !isWord(info.token) {
			continue
		}
		word := wordAt(infos, i)
		if word == "WHERE" && isKeywordAt(infos, i, "WHERE") {
			if wherePos < 0 {
				wherePos = info.start
				whereCondStart = info.end
			}
			continue
		}
		var boundary bool
		switch statementType {
		case "SELECT":
			switch word {
			case "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "HAVING",
				"WINDOW", "QUALIFY", "UNION", "EXCEPT", "INTERSECT",
				"INTERSECTION", "MINUS", "CONNECT", "MODEL":
				boundary = isKeywordAt(infos, i, word)
			}
		case "UPDATE", "DELETE":
			switch word {
			case "RETURNING", "ORDER", "LIMIT", "OFFSET", "FETCH":
				boundary = isKeywordAt(infos, i, word)
			}
		}
		if boundary && info.start < insertionPos {
			insertionPos = info.start
		}
	}
	if wherePos >= 0 && insertionPos < whereCondStart {
		insertionPos = fallbackEnd
	}
	return wherePos, whereCondStart, insertionPos
}

func mergeArgsForInsertion(ctx context.Context, query string, args, added []any, insertionPos int, argPrefix int) []any {
	kind := detectPlaceholderKind(ctx, query)
	if kind != placeholderQuestion || len(added) == 0 {
		return append(args, added...)
	}
	before := argPrefix + countQuestionMarksBefore(query, insertionPos)
	if before < 0 {
		before = 0
	}
	if before > len(args) {
		before = len(args)
	}
	merged := make([]any, 0, len(args)+len(added))
	merged = append(merged, args[:before]...)
	merged = append(merged, added...)
	merged = append(merged, args[before:]...)
	return merged
}

// rewriteInsert enforces the tenant column on the INSERT target and scopes
// any source query / scalar subqueries.
//
// Enforcement semantics:
//   - Tenant column present: every VALUES row / SET assignment / source
//     select expression for that column must be provably the scope value
//     (placeholder argument, named value, or equal literal). A provably
//     different value is a cross-tenant write and is rejected in every
//     mode. An unprovable expression (function call, column reference) is
//     rejected in strict mode and passed through in non-strict mode.
//   - Tenant column absent with an explicit column list (VALUES or SET):
//     the column and scope value are injected, in every mode.
//   - Tenant column absent without a column list, INSERT ... SELECT
//     without the tenant column, DEFAULT VALUES, or a custom-predicate rule
//     (which has no tenant column to enforce): rejected in strict mode,
//     passed through in non-strict mode (documented limitation).
//   - ON CONFLICT / ON DUPLICATE KEY UPDATE assignments to the tenant
//     column are checked the same way as UPDATE SET assignments.
func (h *ResourceScopeHook) rewriteInsert(ctx context.Context, statement string, infos []tokenInfo, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState, coverage []string) (string, []any, int, error) {
	// Scope the source query first, then direct child subqueries outside it
	// (for example scalar subqueries in VALUES rows).
	sourceStart, sourceEnd := insertSourceQueryRange(statement, infos)
	total := 0
	current := statement
	currentArgs := args
	var exclude *statementSegment
	if sourceStart >= 0 && sourceEnd > sourceStart {
		rewrittenSource, updatedArgs, scoped, err := h.rewriteStatement(ctx, current[sourceStart:sourceEnd], currentArgs, argPrefix+countQuestionMarksBefore(current, sourceStart), inheritedCTEs, state)
		if err != nil {
			return statement, args, 0, err
		}
		current = current[:sourceStart] + rewrittenSource + current[sourceEnd:]
		currentArgs = updatedArgs
		total += scoped
		// The source region may have changed length; recompute its span in
		// the new text so child rewriting does not redo it.
		newInfos := buildTokenInfos(sqltoken.Tokenize(current, fullSQLTokenizerConfig()))
		if ns, ne := insertSourceQueryRange(current, newInfos); ns >= 0 {
			exclude = &statementSegment{start: ns, end: ne}
		}
	}
	rewritten, updatedArgs, childScoped, err := h.rewriteDirectChildren(ctx, current, currentArgs, argPrefix, inheritedCTEs, state, exclude)
	if err != nil {
		return statement, args, 0, err
	}
	current, currentArgs = rewritten, updatedArgs
	total += childScoped

	enforced, updatedArgs, enforcedCount, err := h.enforceInsertTarget(ctx, current, currentArgs, argPrefix, inheritedCTEs, state, coverage, total)
	if err != nil {
		return statement, args, 0, err
	}
	return enforced, updatedArgs, total + enforcedCount, nil
}

type insertShape struct {
	target        tableRef
	columns       []string // normalized column names, nil if no column list
	columnListEnd int      // offset of ')' closing the column list, -1 if none
	kind          string   // values, select, set, default, other
	valuesRows    []statementSegment
	setSpan       statementSegment
	sourceStart   int
	sourceEnd     int
}

func parseInsertShape(statement string, infos []tokenInfo) (insertShape, bool) {
	shape := insertShape{columnListEnd: -1, sourceStart: -1, sourceEnd: -1}
	insertIdx := findTopLevelKeyword(infos, "INSERT", 0)
	if insertIdx < 0 {
		insertIdx = findTopLevelKeyword(infos, "REPLACE", 0)
	}
	if insertIdx < 0 {
		return shape, false
	}
	i := nextSignificantIndex(infos, insertIdx+1)
	for i < len(infos) && isWord(infos[i].token) {
		word := wordAt(infos, i)
		if word == "IGNORE" || word == "LOW_PRIORITY" || word == "HIGH_PRIORITY" || word == "DELAYED" || word == "INTO" {
			i = nextSignificantIndex(infos, i+1)
			continue
		}
		break
	}
	if isKeywordAt(infos, i, "ONLY") {
		i = nextSignificantIndex(infos, i+1)
	}
	target, nextIdx, ok := parseTableNameAt(infos, i)
	if !ok {
		return shape, false
	}
	shape.target = target
	i = nextSignificantIndex(infos, nextIdx)
	if isKeywordAt(infos, i, "PARTITION") || isKeywordAt(infos, i, "SUBPARTITION") {
		shape.kind = "other"
		return shape, true
	}
	// Optional target alias before the column list: INSERT INTO t AS p (cols)
	if aliasRaw, afterAlias, _ := parseAliasAt(infos, i); aliasRaw != "" {
		shape.target.aliasRaw = aliasRaw
		shape.target.aliasNorm = normalizeNamePart(aliasRaw)
		i = nextSignificantIndex(infos, afterAlias)
	}
	// Optional column list.
	if i < len(infos) && infos[i].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[i].token.Text) == "(" {
		closeIdx := matchingParenIndex(infos, i)
		if closeIdx < 0 {
			return shape, false
		}
		shape.columnListEnd = infos[closeIdx].start
		for j := i + 1; j < closeIdx; {
			if infos[j].depth == 1 {
				if raw, next, ok := parseNamePartAt(infos, j); ok {
					shape.columns = append(shape.columns, normalizeNamePart(raw))
					j = next
					continue
				}
			}
			j++
		}
		i = nextSignificantIndex(infos, closeIdx+1)
	}
	if i >= len(infos) {
		shape.kind = "other"
		return shape, true
	}
	switch {
	case isKeywordAt(infos, i, "VALUES") || isKeywordAt(infos, i, "VALUE"):
		shape.kind = "values"
		shape.valuesRows = parseValuesRows(statement, infos, i+1)
	case isKeywordAt(infos, i, "SET"):
		shape.kind = "set"
		end := len(statement)
		for j := i + 1; j < len(infos); j++ {
			if infos[j].depth != 0 {
				continue
			}
			if infos[j].token.Type == sqltoken.Semicolon {
				end = infos[j].start
				break
			}
			if isKeywordAt(infos, j, "ON") {
				next := nextSignificantIndex(infos, j+1)
				if isKeywordAt(infos, next, "DUPLICATE") {
					end = infos[j].start
					break
				}
			}
			if isKeywordAt(infos, j, "RETURNING") {
				end = infos[j].start
				break
			}
		}
		shape.setSpan = statementSegment{start: infos[i].end, end: end}
	case isKeywordAt(infos, i, "DEFAULT"):
		shape.kind = "default"
	case isKeywordAt(infos, i, "SELECT") || isKeywordAt(infos, i, "WITH") || isKeywordAt(infos, i, "TABLE"):
		shape.kind = "select"
		shape.sourceStart, shape.sourceEnd = insertSourceQueryRange(statement, infos)
	default:
		if infos[i].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[i].token.Text) == "(" {
			shape.kind = "select"
			shape.sourceStart, shape.sourceEnd = insertSourceQueryRange(statement, infos)
		} else {
			shape.kind = "other"
		}
	}
	return shape, true
}

func parseValuesRows(statement string, infos []tokenInfo, startIdx int) []statementSegment {
	var rows []statementSegment
	i := startIdx
	for i < len(infos) {
		i = nextSignificantIndex(infos, i)
		if i >= len(infos) {
			break
		}
		if infos[i].depth == 0 && isWord(infos[i].token) {
			// ON CONFLICT / RETURNING / etc. ends the rows.
			break
		}
		if infos[i].token.Type == sqltoken.Semicolon {
			break
		}
		if infos[i].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[i].token.Text) == "(" && infos[i].depth == 0 {
			closeIdx := matchingParenIndex(infos, i)
			if closeIdx < 0 {
				break
			}
			rows = append(rows, statementSegment{start: infos[i].start, end: infos[closeIdx].end})
			i = closeIdx + 1
			continue
		}
		if infos[i].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[i].token.Text) == "," && infos[i].depth == 0 {
			i++
			continue
		}
		break
	}
	return rows
}

// splitTopLevelExprs splits a comma-separated expression list (the inside
// of a VALUES row, a SET assignment list, a select list) at paren depth
// relative to the list itself.
func splitTopLevelExprs(text string) []statementSegment {
	infos := buildTokenInfos(sqltoken.Tokenize(text, fullSQLTokenizerConfig()))
	var segments []statementSegment
	start := 0
	for _, info := range infos {
		if info.depth == 0 && info.token.Type == sqltoken.Punctuation && strings.TrimSpace(info.token.Text) == "," {
			segments = append(segments, statementSegment{start: start, end: info.start})
			start = info.end
		}
	}
	segments = append(segments, statementSegment{start: start, end: len(text)})
	// Drop a trailing empty segment from a trailing comma.
	if len(segments) > 1 && strings.TrimSpace(text[segments[len(segments)-1].start:segments[len(segments)-1].end]) == "" {
		segments = segments[:len(segments)-1]
	}
	return segments
}

func (h *ResourceScopeHook) enforceInsertTarget(ctx context.Context, statement string, args []any, argPrefix int, inheritedCTEs map[string]struct{}, state *rewriteState, coverage []string, alreadyScoped int) (string, []any, int, error) {
	infos := buildTokenInfos(sqltoken.Tokenize(statement, fullSQLTokenizerConfig()))
	shape, ok := parseInsertShape(statement, infos)
	if !ok {
		return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped, "INSERT target not recognized")
	}
	ref := shape.target
	if !ref.qualified && isCTEName(ref.tablePart, inheritedCTEs) {
		// Inserting into a CTE name is not a base-table write.
		return statement, args, 0, nil
	}
	rule, status := h.matchRule(ref)
	if status == matchNone {
		if h.strictAllTables {
			err := scopeErr(ScopeDenyMissingRule, fmt.Sprintf("resource scope rule missing for table %q", ref.table))
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: "INSERT", ReasonCode: ScopeDenyMissingRule, Reason: err.Error(), Coverage: coverage, Query: statement})
			return statement, args, 0, err
		}
		if alreadyScoped == 0 {
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: "INSERT", Reason: "no rule for insert target", Coverage: coverage, Query: statement})
		}
		return statement, args, 0, nil
	}
	if rule.Invalid != "" {
		err := scopeErr(ScopeDenyInvalidRule, rule.Invalid)
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: "INSERT", ReasonCode: ScopeDenyInvalidRule, Reason: err.Error(), Coverage: coverage, Query: statement})
		return statement, args, 0, err
	}
	if status == matchAmbiguous && h.strictMode {
		err := scopeErr(ScopeDenyUnknownShape, fmt.Sprintf(
			"resource scope rejected ambiguous insert target %q for rule %q in strict mode; qualify the target or the rule to match exactly",
			ref.table, rule.TableKey))
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: "INSERT", ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Coverage: coverage, Query: statement})
		return statement, args, 0, err
	}
	if rule.ColumnNorm == "" {
		// Custom-predicate rule: no tenant column to enforce on writes.
		return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped,
			fmt.Sprintf("insert into ruled table %q cannot be enforced for a custom-predicate rule without a Column", ref.table))
	}
	scopeValue, err := h.scopeValueForRule(ctx, rule, state)
	if err != nil {
		se, _ := err.(*ScopeError)
		decision := ScopeDecision{Action: ScopeDecisionRejected, StatementType: "INSERT", Reason: err.Error(), Coverage: coverage, Query: statement}
		if se != nil {
			decision.ReasonCode = se.Code
		}
		h.emitAudit(ctx, decision)
		return statement, args, 0, err
	}

	// ON CONFLICT / ON DUPLICATE KEY UPDATE tenant assignments.
	if err := h.checkInsertConflictAssignments(ctx, statement, infos, rule, scopeValue, args, argPrefix, state); err != nil {
		se, _ := err.(*ScopeError)
		decision := ScopeDecision{Action: ScopeDecisionRejected, StatementType: "INSERT", Reason: err.Error(), Coverage: coverage, Query: statement}
		if se != nil {
			decision.ReasonCode = se.Code
		}
		h.emitAudit(ctx, decision)
		return statement, args, 0, err
	}

	tenantIdx := -1
	for i, column := range shape.columns {
		if column == rule.ColumnNorm {
			tenantIdx = i
			break
		}
	}
	alloc := newPlaceholderAllocator(ctx, statement, len(args), state)

	verify := func(expr string, exprOffset int) error {
		return h.verifyScopeExpr(ctx, expr, statement, exprOffset, scopeValue, args, argPrefix, state, ref.table)
	}

	switch shape.kind {
	case "values":
		if len(shape.valuesRows) == 0 {
			return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped, "INSERT VALUES rows not recognized")
		}
		if tenantIdx >= 0 {
			for _, row := range shape.valuesRows {
				inner := statement[row.start+1 : row.end-1]
				exprs := splitTopLevelExprs(inner)
				if tenantIdx >= len(exprs) {
					return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped, "INSERT VALUES row has fewer expressions than columns")
				}
				expr := exprs[tenantIdx]
				if err := verify(inner[expr.start:expr.end], row.start+1+expr.start); err != nil {
					return statement, args, 0, err
				}
			}
			h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionScoped, StatementType: "INSERT", Reason: "tenant column verified against scope value", Coverage: coverage, MatchedTables: []string{ref.table}, AppliedRules: []string{rule.TableKey}, AddedPredicate: 1, Query: statement})
			return statement, args, 1, nil
		}
		if shape.columns == nil {
			return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped,
				fmt.Sprintf("insert into ruled table %q without a column list cannot be scope-enforced", ref.table))
		}
		// Inject tenant column + scope value into every row.
		var edits []textEdit
		edits = append(edits, textEdit{
			start: shape.columnListEnd, end: shape.columnListEnd, argPos: shape.columnListEnd,
			text: ", " + rule.ColumnEmit,
		})
		sharedPlaceholder := ""
		for _, row := range shape.valuesRows {
			placeholder := sharedPlaceholder
			var addedArgs []any
			if placeholder == "" {
				var err error
				placeholder, err = alloc(scopeValue)
				if err != nil {
					return statement, args, 0, err
				}
				if !state.named {
					addedArgs = []any{scopeValue}
				}
				if placeholder != "?" {
					// $n / @pN / :named can be reused for every row.
					sharedPlaceholder = placeholder
				}
			}
			edits = append(edits, textEdit{
				start: row.end - 1, end: row.end - 1, argPos: row.end - 1,
				text: ", " + placeholder, addedArgs: addedArgs,
			})
		}
		rewritten, updatedArgs := applyEdits(ctx, statement, args, argPrefix, edits)
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionScoped, StatementType: "INSERT", Reason: "tenant column injected with scope value", Coverage: coverage, MatchedTables: []string{ref.table}, AppliedRules: []string{rule.TableKey}, AddedPredicate: 1, Query: rewritten})
		return rewritten, updatedArgs, 1, nil
	case "set":
		assignments := statement[shape.setSpan.start:shape.setSpan.end]
		for _, seg := range splitTopLevelExprs(assignments) {
			lhs, rhs, rhsOffset, isAssign := splitAssignment(assignments[seg.start:seg.end])
			if !isAssign {
				continue
			}
			if assignmentColumn(lhs) == rule.ColumnNorm {
				if err := verify(rhs, shape.setSpan.start+seg.start+rhsOffset); err != nil {
					return statement, args, 0, err
				}
				h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionScoped, StatementType: "INSERT", Reason: "tenant column verified against scope value", Coverage: coverage, MatchedTables: []string{ref.table}, AppliedRules: []string{rule.TableKey}, AddedPredicate: 1, Query: statement})
				return statement, args, 1, nil
			}
		}
		placeholder, err := alloc(scopeValue)
		if err != nil {
			return statement, args, 0, err
		}
		var addedArgs []any
		if !state.named {
			addedArgs = []any{scopeValue}
		}
		edit := textEdit{
			start: shape.setSpan.end, end: shape.setSpan.end, argPos: shape.setSpan.end,
			text: ", " + rule.ColumnEmit + " = " + placeholder, addedArgs: addedArgs,
		}
		rewritten, updatedArgs := applyEdits(ctx, statement, args, argPrefix, []textEdit{edit})
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionScoped, StatementType: "INSERT", Reason: "tenant column injected with scope value", Coverage: coverage, MatchedTables: []string{ref.table}, AppliedRules: []string{rule.TableKey}, AddedPredicate: 1, Query: rewritten})
		return rewritten, updatedArgs, 1, nil
	case "select":
		if tenantIdx < 0 {
			return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped,
				fmt.Sprintf("insert into ruled table %q from a query without the tenant column cannot be scope-enforced", ref.table))
		}
		if shape.sourceStart < 0 {
			return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped, "INSERT source query not recognized")
		}
		source := statement[shape.sourceStart:shape.sourceEnd]
		selectExprs, selectListOffset, ok := parseSelectList(source)
		if !ok || tenantIdx >= len(selectExprs) {
			return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped, "INSERT source select list not recognized")
		}
		expr := selectExprs[tenantIdx]
		if err := verify(source[expr.start:expr.end], shape.sourceStart+expr.start); err != nil {
			return statement, args, 0, err
		}
		_ = selectListOffset
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionScoped, StatementType: "INSERT", Reason: "tenant column verified against scope value", Coverage: coverage, MatchedTables: []string{ref.table}, AppliedRules: []string{rule.TableKey}, AddedPredicate: 1, Query: statement})
		return statement, args, 1, nil
	default:
		return h.insertUnknown(ctx, statement, args, coverage, alreadyScoped,
			fmt.Sprintf("insert into ruled table %q with shape %q cannot be scope-enforced", ref.table, shape.kind))
	}
}

func (h *ResourceScopeHook) insertUnknown(ctx context.Context, statement string, args []any, coverage []string, alreadyScoped int, reason string) (string, []any, int, error) {
	if h.compatibilityMode {
		decision := ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: "INSERT", Reason: "compatibility mode passthrough: " + reason, Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement}
		if err := h.enforcePassthroughBudget(ctx, decision); err != nil {
			return statement, args, 0, err
		}
		h.emitAudit(ctx, decision)
		return statement, args, 0, nil
	}
	if h.strictMode || h.rejectUnknownShapes {
		err := scopeErr(ScopeDenyUnknownShape, "resource scope rejected insert: "+reason)
		h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionRejected, StatementType: "INSERT", ReasonCode: ScopeDenyUnknownShape, Reason: err.Error(), Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement})
		return statement, args, 0, err
	}
	// Non-strict: documented passthrough. The source query and subqueries
	// have still been scoped; only target enforcement is skipped.
	h.emitAudit(ctx, ScopeDecision{Action: ScopeDecisionPassthrough, StatementType: "INSERT", Reason: reason + " (non-strict passthrough)", Confidence: ScopeConfidenceLow, Coverage: coverage, Query: statement})
	return statement, args, 0, nil
}

// parseSelectList returns the top-level select-list expressions of a SELECT
// (or the first branch of a set operation) with offsets into source.
func parseSelectList(source string) ([]statementSegment, int, bool) {
	infos := buildTokenInfos(sqltoken.Tokenize(source, fullSQLTokenizerConfig()))
	selectIdx := -1
	for i, info := range infos {
		if info.depth == 0 && isKeywordAt(infos, i, "SELECT") {
			selectIdx = i
			break
		}
		if info.depth == 0 && isWord(info.token) && wordAt(infos, i) != "WITH" {
			// CTE names etc. may precede; keep scanning for SELECT at depth 0
			// only before any FROM.
			if wordAt(infos, i) == "FROM" {
				break
			}
		}
	}
	if selectIdx < 0 {
		return nil, 0, false
	}
	listStart := infos[selectIdx].end
	listEnd := len(source)
	for i := selectIdx + 1; i < len(infos); i++ {
		if infos[i].depth != 0 {
			continue
		}
		if isKeywordAt(infos, i, "FROM") || isKeywordAt(infos, i, "WHERE") ||
			isKeywordAt(infos, i, "GROUP") || isKeywordAt(infos, i, "ORDER") ||
			isKeywordAt(infos, i, "UNION") || isKeywordAt(infos, i, "LIMIT") {
			listEnd = infos[i].start
			break
		}
		if infos[i].token.Type == sqltoken.Semicolon {
			listEnd = infos[i].start
			break
		}
	}
	list := source[listStart:listEnd]
	// Strip DISTINCT / ALL.
	trimmed := strings.TrimSpace(list)
	upper := strings.ToUpper(trimmed)
	for _, prefix := range []string{"DISTINCT ", "ALL "} {
		if strings.HasPrefix(upper, prefix) {
			offset := strings.Index(upper, prefix) + len(prefix)
			listStart += offset
			list = source[listStart:listEnd]
			break
		}
	}
	segments := splitTopLevelExprs(list)
	for i := range segments {
		segments[i].start += listStart
		segments[i].end += listStart
	}
	return segments, listStart, true
}

// splitAssignment splits "lhs = rhs" at the top-level '='. rhsOffset is the
// offset of rhs within text.
func splitAssignment(text string) (lhs, rhs string, rhsOffset int, ok bool) {
	infos := buildTokenInfos(sqltoken.Tokenize(text, fullSQLTokenizerConfig()))
	for _, info := range infos {
		if info.depth != 0 {
			continue
		}
		if info.token.Type == sqltoken.Punctuation && strings.TrimSpace(info.token.Text) == "=" {
			return strings.TrimSpace(text[:info.start]), text[info.end:], info.end, true
		}
		// := and comparison operators are not assignments here; the
		// tokenizer emits them as punctuation runs, so a bare "=" token is
		// the assignment form in SET clauses.
	}
	return "", "", 0, false
}

// assignmentColumn extracts the normalized column name from an assignment
// LHS, which may be qualified (alias.column).
func assignmentColumn(lhs string) string {
	lhs = strings.TrimSpace(lhs)
	if dot := strings.LastIndex(lhs, "."); dot >= 0 {
		lhs = lhs[dot+1:]
	}
	return normalizeNamePart(lhs)
}

func assignmentQualifier(lhs string) string {
	lhs = strings.TrimSpace(lhs)
	if dot := strings.LastIndex(lhs, "."); dot >= 0 {
		return normalizeNamePart(lhs[:dot])
	}
	return ""
}

// verifyScopeExpr checks that an expression provably equals the scope
// value. Provably-different values are cross-tenant writes (rejected in
// every mode); unprovable expressions are rejected in strict mode and
// passed through in non-strict mode.
func (h *ResourceScopeHook) verifyScopeExpr(ctx context.Context, expr, statement string, exprOffset int, scopeValue any, args []any, argPrefix int, state *rewriteState, table string) error {
	trimmed := strings.TrimSpace(expr)
	// Strip one layer of wrapping parentheses.
	for len(trimmed) >= 2 && trimmed[0] == '(' && trimmed[len(trimmed)-1] == ')' {
		inner := trimmed[1 : len(trimmed)-1]
		if !parensWrapWhole(inner) {
			break
		}
		trimmed = strings.TrimSpace(inner)
	}
	unprovable := func() error {
		if h.strictMode || h.rejectUnknownShapes {
			return scopeErr(ScopeDenyUnknownShape, fmt.Sprintf(
				"resource scope cannot verify tenant column value for table %q from expression %q in strict mode", table, trimmed))
		}
		return nil
	}
	crossTenant := func(got any) error {
		return scopeErr(ScopeDenyCrossTenantWrite, fmt.Sprintf(
			"resource scope rejected cross-tenant write to table %q: tenant value %v does not match scope value %v", table, got, scopeValue))
	}

	infos := buildTokenInfos(sqltoken.Tokenize(trimmed, fullSQLTokenizerConfig()))
	sig := make([]tokenInfo, 0, len(infos))
	for _, info := range infos {
		if info.token.Type != sqltoken.Whitespace && info.token.Type != sqltoken.Comment {
			sig = append(sig, info)
		}
	}
	if len(sig) == 1 {
		token := sig[0].token
		switch token.Type {
		case sqltoken.QuestionMark:
			if state.named {
				return unprovable()
			}
			idx := argPrefix + countQuestionMarksBefore(statement, exprOffset)
			if idx < 0 || idx >= len(args) {
				return unprovable()
			}
			if !equalScopeValue(args[idx], scopeValue) {
				return crossTenant(args[idx])
			}
			return nil
		case sqltoken.DollarNumber, sqltoken.AtWord:
			if state.named {
				return unprovable()
			}
			numText := strings.TrimLeft(token.Text, "$@pP")
			num, err := strconv.Atoi(numText)
			if err != nil || num < 1 || num > len(args) {
				return unprovable()
			}
			if !equalScopeValue(args[num-1], scopeValue) {
				return crossTenant(args[num-1])
			}
			return nil
		case sqltoken.ColonWord:
			name := strings.TrimPrefix(token.Text, ":")
			if err := state.prepareContainer(); err != nil {
				return err
			}
			for _, m := range state.containerMaps {
				value, exists := m[name]
				if !exists {
					if injected, ok := state.injected[name]; ok {
						value, exists = injected, true
					}
				}
				if !exists {
					return unprovable()
				}
				if !equalScopeValue(value, scopeValue) {
					return crossTenant(value)
				}
			}
			return nil
		case sqltoken.Number:
			if equalNumericLiteral(token.Text, scopeValue) {
				return nil
			}
			if isNumericValue(scopeValue) {
				return crossTenant(token.Text)
			}
			return unprovable()
		case sqltoken.Literal:
			if literal, ok := unquoteSQLString(token.Text); ok {
				if equalScopeValue(literal, scopeValue) {
					return nil
				}
				if _, isString := scopeValue.(string); isString {
					return crossTenant(literal)
				}
			}
			return unprovable()
		}
	}
	if len(sig) == 2 && sig[0].token.Type == sqltoken.Punctuation &&
		strings.TrimSpace(sig[0].token.Text) == ":" && sig[1].token.Type == sqltoken.Word {
		// :_name form (see scanPlaceholders).
		name := sig[1].token.Text
		if err := state.prepareContainer(); err != nil {
			return err
		}
		for _, m := range state.containerMaps {
			value, exists := m[name]
			if !exists {
				if injected, ok := state.injected[name]; ok {
					value, exists = injected, true
				}
			}
			if !exists {
				return unprovable()
			}
			if !equalScopeValue(value, scopeValue) {
				return crossTenant(value)
			}
		}
		return nil
	}
	if len(sig) == 2 && sig[0].token.Type == sqltoken.Punctuation &&
		(strings.TrimSpace(sig[0].token.Text) == "-" || strings.TrimSpace(sig[0].token.Text) == "+") &&
		sig[1].token.Type == sqltoken.Number {
		literal := strings.TrimSpace(sig[0].token.Text) + sig[1].token.Text
		if equalNumericLiteral(literal, scopeValue) {
			return nil
		}
		if isNumericValue(scopeValue) {
			return crossTenant(literal)
		}
		return unprovable()
	}
	return unprovable()
}

func parensWrapWhole(inner string) bool {
	depth := 0
	infos := buildTokenInfos(sqltoken.Tokenize(inner, fullSQLTokenizerConfig()))
	for _, info := range infos {
		if info.token.Type != sqltoken.Punctuation {
			continue
		}
		switch strings.TrimSpace(info.token.Text) {
		case "(":
			depth++
		case ")":
			depth--
			if depth < 0 {
				return false
			}
		}
	}
	return depth == 0
}

func unquoteSQLString(literal string) (string, bool) {
	literal = strings.TrimSpace(literal)
	if len(literal) >= 2 && literal[0] == '\'' && literal[len(literal)-1] == '\'' {
		return strings.ReplaceAll(literal[1:len(literal)-1], "''", "'"), true
	}
	return "", false
}

func isNumericValue(value any) bool {
	if value == nil {
		return false
	}
	switch reflect.ValueOf(value).Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	default:
		return false
	}
}

func numericAsFloat(value any) (float64, bool) {
	if !isNumericValue(value) {
		return 0, false
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Float32, reflect.Float64:
		return v.Float(), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return float64(v.Uint()), true
	default:
		return float64(v.Int()), true
	}
}

func equalNumericLiteral(literal string, scopeValue any) bool {
	scopeFloat, ok := numericAsFloat(scopeValue)
	if !ok {
		return false
	}
	literalFloat, err := strconv.ParseFloat(strings.TrimSpace(literal), 64)
	if err != nil {
		return false
	}
	return literalFloat == scopeFloat
}

func equalScopeValue(a, b any) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	if af, ok := numericAsFloat(a); ok {
		if bf, ok := numericAsFloat(b); ok {
			return af == bf
		}
	}
	if as, ok := a.(string); ok {
		if bb, ok := b.([]byte); ok {
			return as == string(bb)
		}
	}
	if ab, ok := a.([]byte); ok {
		if bs, ok := b.(string); ok {
			return string(ab) == bs
		}
	}
	return false
}

// checkSetAssignments verifies UPDATE/MERGE SET assignments to a ruled
// tenant column.
func (h *ResourceScopeHook) checkSetAssignments(ctx context.Context, statement string, infos []tokenInfo, statementType string, aliasRules map[string]compiledScopeRule, targetRule *compiledScopeRule, args []any, argPrefix int, state *rewriteState) error {
	if len(aliasRules) == 0 && targetRule == nil {
		return nil
	}
	for i, info := range infos {
		if info.depth != 0 || !isKeywordAt(infos, i, "SET") {
			continue
		}
		// Assignment list ends at FROM/WHERE/RETURNING/ORDER/LIMIT (UPDATE)
		// or WHEN/OUTPUT/RETURNING (MERGE).
		end := len(statement)
		for j := i + 1; j < len(infos); j++ {
			if infos[j].depth != 0 {
				continue
			}
			if infos[j].token.Type == sqltoken.Semicolon {
				end = infos[j].start
				break
			}
			if isWord(infos[j].token) {
				word := wordAt(infos, j)
				if word == "FROM" || word == "WHERE" || word == "RETURNING" ||
					word == "ORDER" || word == "LIMIT" || word == "WHEN" || word == "OUTPUT" {
					end = infos[j].start
					break
				}
			}
		}
		assignments := statement[info.end:end]
		for _, seg := range splitTopLevelExprs(assignments) {
			text := assignments[seg.start:seg.end]
			lhs, rhs, rhsOffset, isAssign := splitAssignment(text)
			if !isAssign {
				continue
			}
			column := assignmentColumn(lhs)
			qualifier := assignmentQualifier(lhs)
			var rule *compiledScopeRule
			if qualifier != "" {
				if matched, ok := aliasRules[qualifier]; ok {
					ruleCopy := matched
					rule = &ruleCopy
				}
			} else if targetRule != nil {
				rule = targetRule
			}
			if rule == nil || rule.ColumnNorm == "" || column != rule.ColumnNorm {
				continue
			}
			// No-op self-assignment is safe.
			rhsTrimmed := strings.TrimSpace(rhs)
			if strings.EqualFold(rhsTrimmed, lhs) || assignmentColumn(rhsTrimmed) == column &&
				(assignmentQualifier(rhsTrimmed) == qualifier || assignmentQualifier(rhsTrimmed) == "") &&
				isPlainColumnRef(rhsTrimmed) {
				continue
			}
			scopeValue, err := h.scopeValueForRule(ctx, *rule, state)
			if err != nil {
				return err
			}
			if err := h.verifyScopeExpr(ctx, rhs, statement, info.end+seg.start+rhsOffset, scopeValue, args, argPrefix, state, rule.TableKey); err != nil {
				return err
			}
		}
	}
	return nil
}

func isPlainColumnRef(text string) bool {
	parts := strings.Split(text, ".")
	if len(parts) > 2 {
		return false
	}
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if !plainIdentifierRe.MatchString(part) && !isQuotedName(part) {
			return false
		}
	}
	return true
}

// checkInsertConflictAssignments verifies ON CONFLICT ... DO UPDATE SET /
// ON DUPLICATE KEY UPDATE assignments to the tenant column. Assigning
// EXCLUDED.tenant_id / VALUES(tenant_id) is safe because the inserted row
// itself was verified/injected above.
func (h *ResourceScopeHook) checkInsertConflictAssignments(ctx context.Context, statement string, infos []tokenInfo, rule compiledScopeRule, scopeValue any, args []any, argPrefix int, state *rewriteState) error {
	// MySQL ON DUPLICATE KEY UPDATE col = expr [, ...] has no SET keyword.
	for i, info := range infos {
		if info.depth != 0 || !isKeywordAt(infos, i, "DUPLICATE") {
			continue
		}
		updateIdx := findTopLevelKeyword(infos, "UPDATE", i+1)
		if updateIdx < 0 {
			continue
		}
		// If a SET follows UPDATE, the SET-clause scan below handles it.
		next := nextSignificantIndex(infos, updateIdx+1)
		if isKeywordAt(infos, next, "SET") {
			continue
		}
		end := len(statement)
		for j := updateIdx + 1; j < len(infos); j++ {
			if infos[j].depth != 0 {
				continue
			}
			if infos[j].token.Type == sqltoken.Semicolon || isKeywordAt(infos, j, "RETURNING") {
				end = infos[j].start
				break
			}
		}
		assignments := statement[infos[updateIdx].end:end]
		if err := h.checkConflictAssignmentList(ctx, statement, assignments, infos[updateIdx].end, rule, scopeValue, args, argPrefix, state); err != nil {
			return err
		}
	}
	for i, info := range infos {
		if info.depth != 0 || !isKeywordAt(infos, i, "SET") {
			continue
		}
		// Only SET clauses that belong to a conflict/duplicate tail: they
		// appear after ON CONFLICT / ON DUPLICATE at depth 0. The primary
		// INSERT ... SET clause is handled by the caller.
		isConflictSet := false
		for j := 0; j < i; j++ {
			if infos[j].depth == 0 && (isKeywordAt(infos, j, "CONFLICT") || isKeywordAt(infos, j, "DUPLICATE")) {
				isConflictSet = true
				break
			}
		}
		if !isConflictSet {
			continue
		}
		end := len(statement)
		for j := i + 1; j < len(infos); j++ {
			if infos[j].depth != 0 {
				continue
			}
			if infos[j].token.Type == sqltoken.Semicolon || isKeywordAt(infos, j, "RETURNING") || isKeywordAt(infos, j, "WHERE") {
				end = infos[j].start
				break
			}
		}
		assignments := statement[info.end:end]
		if err := h.checkConflictAssignmentList(ctx, statement, assignments, info.end, rule, scopeValue, args, argPrefix, state); err != nil {
			return err
		}
	}
	return nil
}

func (h *ResourceScopeHook) checkConflictAssignmentList(ctx context.Context, statement, assignments string, assignmentsOffset int, rule compiledScopeRule, scopeValue any, args []any, argPrefix int, state *rewriteState) error {
	for _, seg := range splitTopLevelExprs(assignments) {
		text := assignments[seg.start:seg.end]
		lhs, rhs, rhsOffset, isAssign := splitAssignment(text)
		if !isAssign || assignmentColumn(lhs) != rule.ColumnNorm {
			continue
		}
		rhsTrimmed := strings.TrimSpace(rhs)
		upper := strings.ToUpper(rhsTrimmed)
		if upper == "EXCLUDED."+strings.ToUpper(rule.ColumnNorm) ||
			upper == "VALUES("+strings.ToUpper(rule.ColumnNorm)+")" ||
			strings.EqualFold(rhsTrimmed, lhs) {
			continue
		}
		if err := h.verifyScopeExpr(ctx, rhs, statement, assignmentsOffset+seg.start+rhsOffset, scopeValue, args, argPrefix, state, rule.TableKey); err != nil {
			return err
		}
	}
	return nil
}

// Placeholder detection is token-based, so $1 / @p1 / :name / ? inside
// string literals, quoted identifiers, dollar-quoted strings, and comments
// are never mistaken for placeholders.
type placeholderScan struct {
	named     []string
	question  int
	hasDollar bool
	dollarMax int
	hasAt     bool
	atMax     int
}

var atParamTokenRe = regexp.MustCompile(`(?i)^@p(\d+)$`)

func scanPlaceholders(query string) placeholderScan {
	var scan placeholderScan
	infos := buildTokenInfos(sqltoken.Tokenize(query, fullSQLTokenizerConfig()))
	for i, info := range infos {
		token := info.token
		switch token.Type {
		case sqltoken.ColonWord:
			scan.named = append(scan.named, strings.TrimPrefix(token.Text, ":"))
		case sqltoken.Punctuation:
			// :_name is a named placeholder for the binder, but the
			// tokenizer only recognizes ColonWord with a leading letter.
			if strings.TrimSpace(token.Text) == ":" && i+1 < len(infos) {
				next := infos[i+1]
				if next.token.Type == sqltoken.Word && next.start == info.end &&
					strings.HasPrefix(next.token.Text, "_") {
					scan.named = append(scan.named, next.token.Text)
				}
			}
		case sqltoken.QuestionMark:
			scan.question++
		case sqltoken.DollarNumber:
			scan.hasDollar = true
			if num, err := strconv.Atoi(strings.TrimPrefix(token.Text, "$")); err == nil && num > scan.dollarMax {
				scan.dollarMax = num
			}
		case sqltoken.AtWord:
			if match := atParamTokenRe.FindStringSubmatch(token.Text); match != nil {
				scan.hasAt = true
				if num, err := strconv.Atoi(match[1]); err == nil && num > scan.atMax {
					scan.atMax = num
				}
			}
		}
	}
	return scan
}

type placeholderKind int

const (
	placeholderQuestion placeholderKind = iota
	placeholderDollar
	placeholderAt
)

func detectPlaceholderKind(ctx context.Context, query string) placeholderKind {
	if driverName, ok := squealx.DriverNameFromContext(ctx); ok {
		if kind, ok := placeholderKindForDriver(driverName); ok {
			return kind
		}
	}
	scan := scanPlaceholders(query)
	if scan.hasDollar {
		return placeholderDollar
	}
	if scan.hasAt {
		return placeholderAt
	}
	return placeholderQuestion
}

func placeholderKindForDriver(driverName string) (placeholderKind, bool) {
	switch strings.ToLower(driverName) {
	case "pgx", "postgres", "cockroach":
		return placeholderDollar, true
	case "sqlserver", "sql-server", "ms-sql":
		return placeholderAt, true
	case "mssql":
		return placeholderQuestion, true
	default:
		return placeholderQuestion, false
	}
}

// newPlaceholderAllocator returns a function that renders the next scope
// placeholder for a value. In named mode the value is captured into the
// named argument copy; otherwise the caller appends it to the arg list.
func newPlaceholderAllocator(ctx context.Context, query string, argCount int, state *rewriteState) func(value any) (string, error) {
	if state != nil && state.named {
		return state.allocateNamed
	}
	kind := detectPlaceholderKind(ctx, query)
	scan := scanPlaceholders(query)
	current := argCount
	if kind == placeholderDollar && scan.dollarMax > current {
		current = scan.dollarMax
	}
	if kind == placeholderAt && scan.atMax > current {
		current = scan.atMax
	}
	return func(value any) (string, error) {
		switch kind {
		case placeholderDollar:
			current++
			return "$" + strconv.Itoa(current), nil
		case placeholderAt:
			current++
			return "@p" + strconv.Itoa(current), nil
		default:
			return "?", nil
		}
	}
}

func countQuestionMarksBefore(query string, pos int) int {
	if pos <= 0 {
		return 0
	}
	tokens := sqltoken.Tokenize(query, fullSQLTokenizerConfig())
	count := 0
	offset := 0
	for _, token := range tokens {
		end := offset + len(token.Text)
		if end > pos {
			break
		}
		if token.Type == sqltoken.QuestionMark {
			count++
		}
		offset = end
	}
	return count
}

type statementSegment struct {
	start int
	end   int
}

func splitTopLevelStatements(query string) []statementSegment {
	tokens := sqltoken.Tokenize(query, fullSQLTokenizerConfig())
	infos := buildTokenInfos(tokens)
	if len(infos) == 0 {
		return nil
	}
	segments := make([]statementSegment, 0, 2)
	start := 0
	for _, info := range infos {
		if info.depth == 0 && info.token.Type == sqltoken.Semicolon {
			segments = append(segments, statementSegment{start: start, end: info.end})
			start = info.end
		}
	}
	if start < len(query) {
		segments = append(segments, statementSegment{start: start, end: len(query)})
	}
	return segments
}

func splitTopLevelSetOperands(statement string, infos []tokenInfo) []statementSegment {
	segments := make([]statementSegment, 0, 2)
	start := 0
	for i := 0; i < len(infos); i++ {
		info := infos[i]
		if info.depth != 0 || !isWord(info.token) {
			continue
		}
		word := wordAt(infos, i)
		if !isSetOperatorWord(word) || !isKeywordAt(infos, i, word) {
			continue
		}
		if start < info.start {
			segments = append(segments, statementSegment{start: start, end: info.start})
		}
		nextStart := info.end
		modIdx := nextSignificantIndex(infos, i+1)
		for modIdx < len(infos) && infos[modIdx].depth == 0 && isWord(infos[modIdx].token) {
			modWord := wordAt(infos, modIdx)
			if !isSetOperatorModifierWord(modWord) {
				break
			}
			nextStart = infos[modIdx].end
			modIdx = nextSignificantIndex(infos, modIdx+1)
		}
		start = nextStart
	}
	if start < len(statement) {
		segments = append(segments, statementSegment{start: start, end: len(statement)})
	}
	if len(segments) <= 1 {
		return nil
	}
	filtered := make([]statementSegment, 0, len(segments))
	for _, seg := range segments {
		if seg.start >= seg.end {
			continue
		}
		if strings.TrimSpace(statement[seg.start:seg.end]) == "" {
			continue
		}
		filtered = append(filtered, seg)
	}
	if len(filtered) <= 1 {
		return nil
	}
	return filtered
}

func isSetOperatorWord(word string) bool {
	switch strings.ToUpper(strings.TrimSpace(word)) {
	case "UNION", "INTERSECT", "INTERSECTION", "EXCEPT", "MINUS":
		return true
	default:
		return false
	}
}

func isSetOperatorModifierWord(word string) bool {
	switch strings.ToUpper(strings.TrimSpace(word)) {
	case "ALL", "DISTINCT":
		return true
	default:
		return false
	}
}

// insertSourceQueryRange locates an INSERT ... SELECT/WITH source query,
// stopping before ON CONFLICT / ON DUPLICATE / RETURNING tails. A SELECT
// inside the column list or a VALUES scalar subquery (depth > 0) is not a
// source query.
func insertSourceQueryRange(statement string, infos []tokenInfo) (start int, end int) {
	start = -1
	end = len(statement)
	insertIdx := findTopLevelKeyword(infos, "INSERT", 0)
	if insertIdx < 0 {
		insertIdx = findTopLevelKeyword(infos, "REPLACE", 0)
	}
	scanFrom := 0
	if insertIdx >= 0 {
		scanFrom = insertIdx + 1
	}
	for i := scanFrom; i < len(infos); i++ {
		info := infos[i]
		if info.depth != 0 || !isWord(info.token) {
			continue
		}
		word := wordAt(infos, i)
		if word == "VALUES" || word == "VALUE" || word == "SET" || word == "DEFAULT" {
			// VALUES/SET form: any later SELECT is a scalar subquery, not
			// the source. (INSERT INTO t (cols) VALUES ((SELECT ...)))
			return -1, -1
		}
		if word == "SELECT" || word == "WITH" || word == "TABLE" {
			start = info.start
			break
		}
	}
	if start < 0 {
		// Parenthesized source: INSERT INTO t (cols) (SELECT ...)
		for i := scanFrom; i < len(infos); i++ {
			info := infos[i]
			if info.depth != 0 || info.token.Type != sqltoken.Punctuation ||
				strings.TrimSpace(info.token.Text) != "(" {
				continue
			}
			inner := nextSignificantIndex(infos, i+1)
			if inner < len(infos) && infos[inner].depth == 1 {
				word := wordAt(infos, inner)
				if word == "SELECT" || word == "WITH" {
					// Distinguish from the column list: a column list
					// contains only identifiers/commas.
					start = info.start
					break
				}
			}
		}
		if start < 0 {
			return -1, -1
		}
	}
	for i := 0; i < len(infos); i++ {
		info := infos[i]
		if info.depth != 0 || !isWord(info.token) || info.start <= start {
			continue
		}
		word := wordAt(infos, i)
		switch word {
		case "RETURNING":
			return start, info.start
		case "ON":
			nextIdx := nextSignificantIndex(infos, i+1)
			if nextIdx < len(infos) && infos[nextIdx].depth == 0 && isWord(infos[nextIdx].token) {
				nextWord := wordAt(infos, nextIdx)
				if nextWord == "CONFLICT" || nextWord == "DUPLICATE" {
					return start, info.start
				}
			}
		}
		if info.token.Type == sqltoken.Semicolon {
			return start, info.start
		}
	}
	return start, end
}

func firstWordFromSQL(sql string) string {
	infos := buildTokenInfos(sqltoken.Tokenize(sql, fullSQLTokenizerConfig()))
	idx := firstSignificantIndex(infos)
	if idx < 0 || !isWord(infos[idx].token) {
		return ""
	}
	return wordAt(infos, idx)
}

func isScopeStatementWord(word string) bool {
	switch strings.ToUpper(strings.TrimSpace(word)) {
	case "SELECT", "WITH", "UPDATE", "DELETE", "MERGE", "INSERT", "TABLE":
		return true
	default:
		return false
	}
}

func firstTopLevelWord(infos []tokenInfo) string {
	for i, info := range infos {
		if info.depth != 0 || !isWord(info.token) {
			continue
		}
		return wordAt(infos, i)
	}
	return ""
}

func mainStatementStart(infos []tokenInfo) int {
	seenWith := false
	for i, info := range infos {
		if info.depth != 0 || !isWord(info.token) {
			continue
		}
		word := wordAt(infos, i)
		if !seenWith {
			if word == "WITH" {
				seenWith = true
			}
			continue
		}
		switch word {
		case "SELECT", "UPDATE", "DELETE", "INSERT", "MERGE", "TABLE", "VALUES":
			return info.start
		}
	}
	return -1
}

func collectCTENames(infos []tokenInfo) map[string]struct{} {
	names := make(map[string]struct{})
	if firstTopLevelWord(infos) != "WITH" {
		return names
	}
	seenWith := false
	expectName := false
	for _, info := range infos {
		if info.depth != 0 {
			continue
		}
		if !seenWith {
			if isWord(info.token) && strings.EqualFold(strings.TrimSpace(info.token.Text), "WITH") {
				seenWith = true
				expectName = true
			}
			continue
		}
		if isWord(info.token) {
			word := strings.ToUpper(strings.TrimSpace(info.token.Text))
			if word == "RECURSIVE" {
				continue
			}
			if word == "SELECT" || word == "UPDATE" || word == "DELETE" || word == "INSERT" || word == "MERGE" || word == "TABLE" {
				break
			}
		}
		if expectName && isIdentifierToken(info.token) && info.token.Type != sqltoken.Literal {
			name := normalizeNamePart(info.token.Text)
			if name != "" && !isReservedCTEKeyword(name) {
				names[name] = struct{}{}
				expectName = false
			}
			continue
		}
		if info.token.Type == sqltoken.Punctuation && strings.TrimSpace(info.token.Text) == "," {
			expectName = true
		}
	}
	return names
}

func isReservedCTEKeyword(name string) bool {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "AS", "MATERIALIZED", "NOT":
		return true
	default:
		return false
	}
}

func mergeCTESets(parent map[string]struct{}, current map[string]struct{}) map[string]struct{} {
	if len(parent) == 0 && len(current) == 0 {
		return nil
	}
	merged := make(map[string]struct{}, len(parent)+len(current))
	for k := range parent {
		merged[k] = struct{}{}
	}
	for k := range current {
		merged[k] = struct{}{}
	}
	return merged
}

func isCTEName(table string, cteNames map[string]struct{}) bool {
	if len(cteNames) == 0 {
		return false
	}
	_, ok := cteNames[table]
	return ok
}

func collectCoverage(statement string, infos []tokenInfo) []string {
	if len(infos) == 0 {
		return nil
	}
	coverage := make(map[string]struct{}, 8)
	if len(directChildStatementRanges(statement, infos)) > 0 {
		coverage["subquery"] = struct{}{}
	}
	first := firstTopLevelWord(infos)
	if first != "" {
		coverage[strings.ToLower(first)] = struct{}{}
	}
	for i, info := range infos {
		if !isWord(info.token) {
			continue
		}
		word := wordAt(infos, i)
		switch word {
		case "WITH":
			coverage["with"] = struct{}{}
		case "JOIN":
			coverage["join"] = struct{}{}
		case "UNION", "INTERSECT", "INTERSECTION", "EXCEPT", "MINUS":
			coverage["set_operation"] = struct{}{}
		case "OVER":
			coverage["window"] = struct{}{}
		case "TABLESAMPLE":
			coverage["tablesample"] = struct{}{}
		}
		if strings.HasPrefix(word, "JSON") {
			coverage["json"] = struct{}{}
		}
	}
	for i := 0; i < len(infos); i++ {
		info := infos[i]
		if info.depth != 0 || !isWord(info.token) {
			continue
		}
		word := wordAt(infos, i)
		if word != "FROM" && word != "JOIN" {
			continue
		}
		next := nextSignificantIndex(infos, i+1)
		if next < len(infos) && infos[next].token.Type == sqltoken.Punctuation && strings.TrimSpace(infos[next].token.Text) == "(" {
			coverage["derived_table"] = struct{}{}
		}
	}
	return sortedKeys(coverage)
}

func evaluateStatementConfidence(statementType string, unknownShape bool, refs []tableRef, coverage []string) ScopeConfidence {
	if unknownShape || len(refs) == 0 {
		return ScopeConfidenceLow
	}
	hasCTE := false
	hasBase := false
	for _, ref := range refs {
		switch ref.origin {
		case ScopeTableOriginCTE:
			hasCTE = true
		case ScopeTableOriginBase:
			hasBase = true
		}
	}
	if hasCTE && !hasBase {
		return ScopeConfidenceMedium
	}
	for _, c := range coverage {
		if c == "set_operation" || c == "window" {
			return ScopeConfidenceMedium
		}
	}
	if statementType == "SELECT" && hasCTE {
		return ScopeConfidenceMedium
	}
	return ScopeConfidenceHigh
}

func sortedKeys(set map[string]struct{}) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for key := range set {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func nextSignificantIndex(infos []tokenInfo, idx int) int {
	for idx < len(infos) {
		t := infos[idx].token.Type
		if t != sqltoken.Whitespace && t != sqltoken.Comment {
			break
		}
		idx++
	}
	return idx
}

func isWord(token sqltoken.Token) bool {
	return token.Type == sqltoken.Word
}

func isIdentifierToken(token sqltoken.Token) bool {
	switch token.Type {
	case sqltoken.Word, sqltoken.Identifier, sqltoken.AtWord, sqltoken.Literal:
		return true
	default:
		return false
	}
}

// normalizeIdentifier and canonicalTableName are retained for compatibility
// with existing helpers/tests. Rule matching itself uses parseQualifiedName
// and matchRule, which do not strip schema qualification.
func normalizeIdentifier(value string) string {
	return normalizeNamePart(value)
}

func canonicalTableName(value string) string {
	parts, ok := parseQualifiedName(value)
	if !ok || len(parts) == 0 {
		return normalizeNamePart(value)
	}
	return parts[len(parts)-1]
}

func fullSQLTokenizerConfig() sqltoken.Config {
	return sqltoken.Config{
		NoticeQuestionMark:       true,
		NoticeDollarNumber:       true,
		NoticeColonWord:          true,
		ColonWordIncludesUnicode: true,
		NoticeHashComment:        true,
		NoticeDollarQuotes:       true,
		NoticeHexNumbers:         true,
		NoticeBinaryNumbers:      true,
		NoticeUAmpPrefix:         true,
		NoticeCharsetLiteral:     true,
		NoticeNotionalStrings:    true,
		NoticeDeliminatedStrings: true,
		NoticeTypedNumbers:       true,
		NoticeMoneyConstants:     true,
		NoticeAtWord:             true,
		NoticeIdentifiers:        true,
	}
}
