package squealx

import (
	"context"
	"fmt"
	"reflect"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// Hook is the hook callback signature
type Hook func(ctx context.Context, query string, args ...interface{}) (context.Context, string, []interface{}, error)

// ErrorHook is the error handling callback signature
type ErrorHook func(ctx context.Context, err error, query string, args ...interface{}) error

type BeforeHook interface {
	Before(ctx context.Context, query string, args ...interface{}) (context.Context, string, []interface{}, error)
}

type AfterHook interface {
	After(ctx context.Context, query string, args ...interface{}) (context.Context, string, []interface{}, error)
}

type ErrorerHook interface {
	OnError(ctx context.Context, err error, query string, args ...interface{}) error
}

// HookPanicError reports a panic raised by a query hook. Hooks execute in the
// caller's request path, so allowing an observability or policy hook to panic
// would otherwise terminate the whole process. The original panic value and a
// stack trace are retained for diagnostics.
type HookPanicError struct {
	Phase string
	Value any
	Stack []byte
}

func (e *HookPanicError) Error() string {
	return fmt.Sprintf("squealx: %s hook panicked: %v", e.Phase, e.Value)
}

type hookRegistry struct {
	before []Hook
	after  []Hook
	onErr  []ErrorHook
}

// hookStore uses copy-on-write snapshots. Query execution only takes a pointer
// read, while the uncommon registration path performs the copy under a lock.
// This keeps hooks safe for dynamic registration without adding a mutex to the
// database hot path.
type hookStore struct {
	mu      sync.Mutex
	current atomic.Pointer[hookRegistry]
}

func newHookStore() *hookStore {
	s := &hookStore{}
	s.current.Store(&hookRegistry{})
	return s
}

var emptyHookRegistry = &hookRegistry{}

func (s *hookStore) snapshot() *hookRegistry {
	if s == nil {
		return emptyHookRegistry
	}
	current := s.current.Load()
	if current == nil {
		return emptyHookRegistry
	}
	return current
}

// empty reports whether no hook of any kind is registered. It is the fast
// path check for query execution: with no hooks there is nothing to invoke
// and no reason to attach the driver name to the context.
func (s *hookStore) empty() bool {
	r := s.snapshot()
	return len(r.before) == 0 && len(r.after) == 0 && len(r.onErr) == 0
}

func (s *hookStore) addBefore(hooks ...Hook) {
	if len(hooks) == 0 {
		return
	}
	s.mu.Lock()
	old := s.current.Load()
	if old == nil {
		old = &hookRegistry{}
	}
	next := &hookRegistry{
		before: append(append([]Hook(nil), old.before...), hooks...),
		after:  old.after,
		onErr:  old.onErr,
	}
	s.current.Store(next)
	s.mu.Unlock()
}

func (s *hookStore) addAfter(hooks ...Hook) {
	if len(hooks) == 0 {
		return
	}
	s.mu.Lock()
	old := s.current.Load()
	if old == nil {
		old = &hookRegistry{}
	}
	next := &hookRegistry{
		before: old.before,
		after:  append(append([]Hook(nil), old.after...), hooks...),
		onErr:  old.onErr,
	}
	s.current.Store(next)
	s.mu.Unlock()
}

func (s *hookStore) addError(hooks ...ErrorHook) {
	if len(hooks) == 0 {
		return
	}
	s.mu.Lock()
	old := s.current.Load()
	if old == nil {
		old = &hookRegistry{}
	}
	next := &hookRegistry{
		before: old.before,
		after:  old.after,
		onErr:  append(append([]ErrorHook(nil), old.onErr...), hooks...),
	}
	s.current.Store(next)
	s.mu.Unlock()
}

func invokeHook(phase string, hook Hook, ctx context.Context, query string, args ...any) (
	outCtx context.Context,
	outQuery string,
	outArgs []any,
	err error,
) {
	defer func() {
		if recovered := recover(); recovered != nil {
			outCtx, outQuery, outArgs = ctx, query, args
			err = &HookPanicError{Phase: phase, Value: recovered, Stack: debug.Stack()}
		}
	}()
	return hook(ctx, query, args...)
}

func invokeErrorHook(hook ErrorHook, ctx context.Context, cause error, query string, args ...any) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = &HookPanicError{Phase: "error", Value: recovered, Stack: debug.Stack()}
		}
	}()
	return hook(ctx, cause, query, args...)
}

func closeIfPossible(value any) error {
	if value == nil {
		return nil
	}
	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		if rv.IsNil() {
			return nil
		}
	}
	if closer, ok := value.(interface{ Close() error }); ok {
		return closer.Close()
	}
	return nil
}

type ctxDriverNameKey struct{}

func withDriverName(ctx context.Context, driverName string) context.Context {
	return context.WithValue(ctx, ctxDriverNameKey{}, driverName)
}

func DriverNameFromContext(ctx context.Context) (string, bool) {
	driverName, ok := ctx.Value(ctxDriverNameKey{}).(string)
	if !ok || driverName == "" {
		return "", false
	}
	return driverName, true
}

// runBeforeHooks runs the Before chain. If a Before hook denies the query
// (returns an error, including a recovered panic), the error hooks are
// invoked with the context/query/args as they stood at the denial, and the
// possibly transformed error is returned.
//
// This compensation is required for hook accounting to stay balanced: hooks
// such as metrics increment in-flight state in Before and decrement it in
// After/OnError. If a later Before hook denies a query and neither After nor
// OnError runs, that state leaks for the life of the process. Error hooks
// must therefore tolerate being called for a query whose own Before never
// ran (an earlier hook denied it); the bundled metrics hook does.
//
// Integrator note: DB.handleBeforeHooks and Tx.handleBeforeHooks (sqlx.go)
// should delegate here instead of open-coding the loop, e.g.
//
//	func (db *DB) handleBeforeHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
//		return db.hooks.snapshot().runBeforeHooks(ctx, query, args...)
//	}
//
//	func (tx *Tx) handleBeforeHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
//		return runBeforeHookList(tx.beforeHooks, tx.onError, ctx, query, args...)
//	}
//
// Callers must not invoke the error hooks again for a Before denial: they
// have already run exactly once here.
func (r *hookRegistry) runBeforeHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	if r == nil {
		return ctx, query, args, nil
	}
	return runBeforeHookList(r.before, r.onErr, ctx, query, args...)
}

func runBeforeHookList(before []Hook, onErr []ErrorHook, ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	var err error
	for _, hook := range before {
		nextCtx, nextQuery, nextArgs, hookErr := invokeHook("before", hook, ctx, query, args...)
		if nextCtx != nil {
			ctx = nextCtx
		}
		if hookErr == nil {
			query, args = nextQuery, nextArgs
			continue
		}
		// Denial: keep the last good query/args unless the denying hook
		// returned replacements, then compensate via the error hooks.
		if nextQuery != "" {
			query = nextQuery
		}
		if nextArgs != nil {
			args = nextArgs
		}
		err = hookErr
		for _, errHook := range onErr {
			if next := invokeErrorHook(errHook, ctx, err, query, args...); next != nil {
				err = next
			}
		}
		return ctx, query, args, err
	}
	return ctx, query, args, nil
}
