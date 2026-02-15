package hereafter

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestThen_Success(t *testing.T) {
	ctx := context.Background()
	source := Manual[int]()

	f := Then(ctx, source, func(ctx context.Context, v int) (string, error) {
		return "result: " + string(rune('0'+v)), nil
	})

	source.Resolve(5)

	select {
	case v := <-f.Value():
		expected := "result: 5"
		if v != expected {
			t.Errorf("expected %s, got %s", expected, v)
		}
	case err := <-f.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestThen_ErrorInFunc(t *testing.T) {
	ctx := context.Background()
	source := Manual[int]()
	expectedErr := errors.New("func error")

	f := Then(ctx, source, func(ctx context.Context, v int) (string, error) {
		return "", expectedErr
	})

	source.Resolve(5)

	select {
	case v := <-f.Value():
		t.Errorf("expected no value, got %s", v)
	case err := <-f.Err():
		if !errors.Is(err, expectedErr) {
			t.Errorf("expected error %v, got %v", expectedErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestThen_SourceError(t *testing.T) {
	ctx := context.Background()
	source := Manual[int]()

	f := Then(ctx, source, func(ctx context.Context, v int) (string, error) {
		return "should not run", nil
	})

	source.Reject(errors.New("source error"))

	select {
	case v := <-f.Value():
		t.Errorf("expected no value, got %s", v)
	case err := <-f.Err():
		if !errors.Is(err, FutureCancelled) {
			t.Errorf("expected FutureCancelled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestWhenRejected_Success(t *testing.T) {
	ctx := context.Background()
	source := Manual[int]()
	expectedErr := errors.New("source error")

	f := WhenRejected(ctx, source, func(ctx context.Context, err error) (string, error) {
		if !errors.Is(err, expectedErr) {
			return "", errors.New("wrong error received")
		}
		return "recovered", nil
	})

	source.Reject(expectedErr)

	select {
	case v := <-f.Value():
		if v != "recovered" {
			t.Errorf("expected recovered, got %s", v)
		}
	case err := <-f.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestWhenRejected_ErrorInFunc(t *testing.T) {
	ctx := context.Background()
	source := Manual[int]()
	expectedErr := errors.New("func error")

	f := WhenRejected(ctx, source, func(ctx context.Context, err error) (string, error) {
		return "", expectedErr
	})

	source.Reject(errors.New("source error"))

	select {
	case v := <-f.Value():
		t.Errorf("expected no value, got %s", v)
	case err := <-f.Err():
		if !errors.Is(err, expectedErr) {
			t.Errorf("expected error %v, got %v", expectedErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestWhenRejected_SourceResolved(t *testing.T) {
	ctx := context.Background()
	source := Manual[int]()

	f := WhenRejected(ctx, source, func(ctx context.Context, err error) (string, error) {
		return "should not run", nil
	})

	source.Resolve(123)

	select {
	case v := <-f.Value():
		t.Errorf("expected no value, got %s", v)
	case err := <-f.Err():
		if !errors.Is(err, FutureCancelled) {
			t.Errorf("expected FutureCancelled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestWhenFinished_Resolved(t *testing.T) {
	ctx := context.Background()
	source := Manual[int]()

	f := WhenFinished(ctx, source, func(ctx context.Context, v int, err error) (string, error) {
		if err != nil {
			return "", err
		}
		return "finished: " + string(rune('0'+v)), nil
	})

	source.Resolve(7)

	select {
	case v := <-f.Value():
		expected := "finished: 7"
		if v != expected {
			t.Errorf("expected %s, got %s", expected, v)
		}
	case err := <-f.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestWhenFinished_Rejected(t *testing.T) {
	ctx := context.Background()
	source := Manual[int]()
	expectedErr := errors.New("source error")

	f := WhenFinished(ctx, source, func(ctx context.Context, v int, err error) (string, error) {
		if !errors.Is(err, expectedErr) {
			return "", errors.New("wrong error received")
		}
		return "finished with error", nil
	})

	source.Reject(expectedErr)

	select {
	case v := <-f.Value():
		if v != "finished with error" {
			t.Errorf("expected finished with error, got %s", v)
		}
	case err := <-f.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestChain_Cancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	source := Manual[int]()

	f := Then(ctx, source, func(ctx context.Context, v int) (string, error) {
		return "never", nil
	})

	cancel()

	select {
	case v := <-f.Value():
		t.Errorf("expected no value, got %s", v)
	case err := <-f.Err():
		if !errors.Is(err, FutureCancelled) {
			t.Errorf("expected FutureCancelled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}
