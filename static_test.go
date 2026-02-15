package hereafter

import (
	"errors"
	"testing"
	"time"
)

func TestNewFromValue(t *testing.T) {
	val := 123
	f := NewFromValue(val)

	// Check Value()
	select {
	case v := <-f.Value():
		if v != val {
			t.Errorf("expected %d, got %d", val, v)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for Value()")
	}

	// Check Err() - should be empty/blocking or closed without value
	select {
	case err := <-f.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(10 * time.Millisecond):
		// Expected timeout or empty channel
	}

	// Check Cancel() - should always return false for static futures
	if f.Cancel() {
		t.Error("Cancel() returned true, expected false")
	}
}

func TestNewFromError(t *testing.T) {
	expectedErr := errors.New("static error")
	f := NewFromError[int](expectedErr)

	// Check Err()
	select {
	case err := <-f.Err():
		if !errors.Is(err, expectedErr) {
			t.Errorf("expected error %v, got %v", expectedErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for Err()")
	}

	// Check Value() - should be empty/blocking or closed without value
	select {
	case v := <-f.Value():
		t.Errorf("expected no value, got %d", v)
	case <-time.After(10 * time.Millisecond):
		// Expected timeout or empty channel
	}

	// Check Cancel() - should always return false for static futures
	if f.Cancel() {
		t.Error("Cancel() returned true, expected false")
	}
}

func TestStatic_MultipleValueCalls(t *testing.T) {
	val := "hello"
	f := NewFromValue(val)

	ch1 := f.Value()
	ch2 := f.Value()

	v1 := <-ch1
	v2 := <-ch2

	if v1 != val || v2 != val {
		t.Errorf("expected %s, got v1=%s, v2=%s", val, v1, v2)
	}

	// Test calling Value() after it's already "resolved"
	v3 := <-f.Value()
	if v3 != val {
		t.Errorf("expected %s, got v3=%s", val, v3)
	}
}

func TestStatic_MultipleErrCalls(t *testing.T) {
	expectedErr := errors.New("fail")
	f := NewFromError[int](expectedErr)

	ch1 := f.Err()
	ch2 := f.Err()

	err1 := <-ch1
	err2 := <-ch2

	if !errors.Is(err1, expectedErr) || !errors.Is(err2, expectedErr) {
		t.Errorf("expected %v, got err1=%v, err2=%v", expectedErr, err1, err2)
	}

	// Test calling Err() after it's already "rejected"
	err3 := <-f.Err()
	if !errors.Is(err3, expectedErr) {
		t.Errorf("expected %v, got err3=%v", expectedErr, err3)
	}
}
