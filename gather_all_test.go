package hereafter

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestGatherAll_Success(t *testing.T) {
	ctx := context.Background()
	f1 := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(10 * time.Millisecond)
		return 1, nil
	})
	f2 := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(20 * time.Millisecond)
		return 2, nil
	})
	f3 := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(5 * time.Millisecond)
		return 3, nil
	})

	gathered := GatherAll(ctx, f1, f2, f3)

	select {
	case v := <-gathered.Value():
		expected := []int{1, 2, 3}
		if !reflect.DeepEqual(v, expected) {
			t.Errorf("expected %v, got %v", expected, v)
		}
	case err := <-gathered.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGatherAll_Empty(t *testing.T) {
	ctx := context.Background()
	gathered := GatherAll[int](ctx)

	select {
	case v := <-gathered.Value():
		if len(v) != 0 {
			t.Errorf("expected empty slice, got %v", v)
		}
	case err := <-gathered.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGatherAll_Error(t *testing.T) {
	ctx := context.Background()
	expectedErr := errors.New("fail")
	f1 := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(10 * time.Millisecond)
		return 1, nil
	})
	f2 := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(5 * time.Millisecond)
		return 0, expectedErr
	})

	gathered := GatherAll(ctx, f1, f2)

	select {
	case v := <-gathered.Value():
		t.Errorf("expected no value, got %v", v)
	case err := <-gathered.Err():
		if !errors.Is(err, expectedErr) {
			t.Errorf("expected error %v, got %v", expectedErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGatherAll_Cancel(t *testing.T) {
	ctx := context.Background()
	f1 := Go(ctx, func(ctx context.Context) (int, error) {
		select {
		case <-ctx.Done():
			return 0, context.Cause(ctx)
		case <-time.After(time.Minute):
			return 1, nil
		}
	})

	gathered := GatherAll(ctx, f1)
	time.Sleep(10 * time.Millisecond)
	gathered.Cancel()

	select {
	case err := <-gathered.Err():
		if !errors.Is(err, FutureCancelled) {
			t.Errorf("expected FutureCancelled, got %v", err)
		}
	case v := <-gathered.Value():
		t.Errorf("expected no value, got %v", v)
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	// Also check that f1 was cancelled
	select {
	case err := <-f1.Err():
		if !errors.Is(err, FutureCancelled) {
			t.Errorf("expected f1 to be cancelled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for f1 cancellation")
	}
}

func TestGatherAll_ContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f1 := Go(ctx, func(ctx context.Context) (int, error) {
		select {
		case <-ctx.Done():
			return 0, context.Cause(ctx)
		case <-time.After(time.Minute):
			return 1, nil
		}
	})

	gathered := GatherAll(ctx, f1)
	cancel()

	select {
	case err := <-gathered.Err():
		if !errors.Is(err, FutureCancelled) && !errors.Is(err, context.Canceled) {
			t.Errorf("expected FutureCancelled or context.Canceled, got %v", err)
		}
	case v := <-gathered.Value():
		t.Errorf("expected no value, got %v", v)
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}
