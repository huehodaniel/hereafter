package hereafter

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestGo_Success(t *testing.T) {
	ctx := context.Background()
	val := 456
	f := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(10 * time.Millisecond)
		return val, nil
	})

	select {
	case v := <-f.Value():
		if v != val {
			t.Errorf("expected %d, got %d", val, v)
		}
	case err := <-f.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestGo_Error(t *testing.T) {
	ctx := context.Background()
	expectedErr := errors.New("something went wrong")
	f := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(10 * time.Millisecond)
		return 0, expectedErr
	})

	select {
	case v := <-f.Value():
		t.Errorf("expected no value, got %d", v)
	case err := <-f.Err():
		if !errors.Is(err, expectedErr) {
			t.Errorf("expected error %v, got %v", expectedErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestGo_Cancel(t *testing.T) {
	ctx := context.Background()
	f := Go(ctx, func(ctx context.Context) (int, error) {
		select {
		case <-ctx.Done():
			return 0, context.Cause(ctx)
		case <-time.After(time.Second * 1000000):
			return 123, nil
		}
	})

	time.Sleep(10 * time.Millisecond)
	if !f.Cancel() {
		t.Error("Cancel() returned false, expected true")
	}

	select {
	case err := <-f.Err():
		if !errors.Is(err, FutureCancelled) {
			t.Errorf("expected FutureCancelled, got %v", err)
		}
	case v := <-f.Value():
		t.Errorf("expected no value, got %d", v)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for cancellation error")
	}

	if f.Cancel() {
		t.Error("Cancel() returned true for already cancelled future")
	}
}

func TestGo_ContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := Go(ctx, func(ctx context.Context) (int, error) {
		select {
		case <-ctx.Done():
			return 0, context.Cause(ctx)
		case <-time.After(time.Second):
			return 123, nil
		}
	})

	cancel()

	select {
	case err := <-f.Err():
		// It might be FutureCancelled because of the AfterFunc in newGoFuture
		// or context.Canceled if the fn returns it.
		// api.go line 160: context.AfterFunc(ctx, func() { future.Cancel() })
		if !errors.Is(err, FutureCancelled) && !errors.Is(err, context.Canceled) {
			t.Errorf("expected FutureCancelled or context.Canceled, got %v", err)
		}
	case v := <-f.Value():
		t.Errorf("expected no value, got %d", v)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestGo_MultipleValueCalls(t *testing.T) {
	ctx := context.Background()
	val := 789
	f := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(50 * time.Millisecond)
		return val, nil
	})

	ch1 := f.Value()
	ch2 := f.Value()

	v1 := <-ch1
	v2 := <-ch2

	if v1 != val || v2 != val {
		t.Errorf("expected %d, got v1=%d, v2=%d", val, v1, v2)
	}

	// Test calling Value() after it's already resolved
	v3 := <-f.Value()
	if v3 != val {
		t.Errorf("expected %d, got v3=%d", val, v3)
	}
}

func TestGo_MultipleErrCalls(t *testing.T) {
	ctx := context.Background()
	expectedErr := errors.New("fail")
	f := Go(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(50 * time.Millisecond)
		return 0, expectedErr
	})

	ch1 := f.Err()
	ch2 := f.Err()

	err1 := <-ch1
	err2 := <-ch2

	if !errors.Is(err1, expectedErr) || !errors.Is(err2, expectedErr) {
		t.Errorf("expected %v, got err1=%v, err2=%v", expectedErr, err1, err2)
	}

	// Test calling Err() after it's already rejected
	err3 := <-f.Err()
	if !errors.Is(err3, expectedErr) {
		t.Errorf("expected %v, got err3=%v", expectedErr, err3)
	}
}
