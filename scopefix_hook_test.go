package squealx

import (
	"context"
	"errors"
	"testing"
)

// (h) runBeforeHookList compensates a Before denial by invoking the error
// hooks exactly once, so hooks that acquire state in Before (metrics
// in-flight counters) can release it.
func TestScopefixRunBeforeHooksCompensatesDenial(t *testing.T) {
	denyErr := errors.New("denied")
	var events []string
	before := []Hook{
		func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
			events = append(events, "before1")
			return ctx, query, args, nil
		},
		func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
			events = append(events, "before2-deny")
			return ctx, query, args, denyErr
		},
		func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
			events = append(events, "before3-must-not-run")
			return ctx, query, args, nil
		},
	}
	onErr := []ErrorHook{
		func(ctx context.Context, err error, query string, args ...any) error {
			events = append(events, "onerror")
			if err != denyErr {
				t.Errorf("expected deny error, got %v", err)
			}
			return err
		},
	}
	_, _, _, err := runBeforeHookList(before, onErr, context.Background(), "SELECT 1")
	if err != denyErr {
		t.Fatalf("expected deny error, got %v", err)
	}
	want := []string{"before1", "before2-deny", "onerror"}
	if len(events) != len(want) {
		t.Fatalf("expected events %v, got %v", want, events)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("expected events %v, got %v", want, events)
		}
	}
}

func TestScopefixRunBeforeHooksSuccessSkipsErrorHooks(t *testing.T) {
	before := []Hook{
		func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
			return ctx, query + " /*rewritten*/", append(args, 42), nil
		},
	}
	onErr := []ErrorHook{
		func(ctx context.Context, err error, query string, args ...any) error {
			t.Error("error hook must not run on success")
			return err
		},
	}
	_, query, args, err := runBeforeHookList(before, onErr, context.Background(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	if query != "SELECT 1 /*rewritten*/" || len(args) != 1 || args[0] != 42 {
		t.Fatalf("unexpected result query=%q args=%#v", query, args)
	}
}

func TestScopefixRunBeforeHooksPanicCompensates(t *testing.T) {
	before := []Hook{
		func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
			panic("boom")
		},
	}
	compensated := false
	onErr := []ErrorHook{
		func(ctx context.Context, err error, query string, args ...any) error {
			compensated = true
			return err
		},
	}
	_, _, _, err := runBeforeHookList(before, onErr, context.Background(), "SELECT 1")
	var panicErr *HookPanicError
	if !errors.As(err, &panicErr) {
		t.Fatalf("expected HookPanicError, got %v", err)
	}
	if !compensated {
		t.Fatal("expected error hook compensation after panic denial")
	}
}
