package hereafter

import (
	"errors"
	"testing"
	"time"
)

func TestManual_Resolve(t *testing.T) {
	mf := Manual[int]()

	val := 123
	if !mf.Resolve(val) {
		t.Fatal("Resolve() returned false, expected true")
	}

	if mf.Resolve(456) {
		t.Error("Resolve() returned true for already resolved future")
	}

	select {
	case v := <-mf.Value():
		if v != val {
			t.Errorf("expected %d, got %d", val, v)
		}
	case err := <-mf.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestManual_Reject(t *testing.T) {
	mf := Manual[int]()

	expectedErr := errors.New("manual error")
	if !mf.Reject(expectedErr) {
		t.Fatal("Reject() returned false, expected true")
	}

	if mf.Reject(errors.New("another error")) {
		t.Error("Reject() returned true for already rejected future")
	}

	select {
	case v := <-mf.Value():
		t.Errorf("expected no value, got %d", v)
	case err := <-mf.Err():
		if !errors.Is(err, expectedErr) {
			t.Errorf("expected error %v, got %v", expectedErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestManual_Cancel(t *testing.T) {
	mf := Manual[int]()

	if !mf.Cancel() {
		t.Fatal("Cancel() returned false, expected true")
	}

	if mf.Cancel() {
		t.Error("Cancel() returned true for already cancelled future")
	}

	if mf.Resolve(123) {
		t.Error("Resolve() returned true for cancelled future")
	}

	select {
	case v := <-mf.Value():
		t.Errorf("expected no value, got %d", v)
	case err := <-mf.Err():
		if !errors.Is(err, FutureCancelled) {
			t.Errorf("expected FutureCancelled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestManual_AsyncResolve(t *testing.T) {
	mf := Manual[string]()

	val := "hello"
	go func() {
		time.Sleep(50 * time.Millisecond)
		mf.Resolve(val)
	}()

	select {
	case v := <-mf.Value():
		if v != val {
			t.Errorf("expected %s, got %s", val, v)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}
}

func TestManual_MultipleValueCalls(t *testing.T) {
	mf := Manual[int]()

	val := 789

	ch1 := mf.Value()
	ch2 := mf.Value()

	mf.Resolve(val)

	v1 := <-ch1
	v2 := <-ch2

	if v1 != val || v2 != val {
		t.Errorf("expected %d, got v1=%d, v2=%d", val, v1, v2)
	}

	// Test calling Value() after it's already resolved
	v3 := <-mf.Value()
	if v3 != val {
		t.Errorf("expected %d, got v3=%d", val, v3)
	}
}

func TestManual_MultipleErrCalls(t *testing.T) {
	mf := Manual[int]()

	expectedErr := errors.New("fail")

	ch1 := mf.Err()
	ch2 := mf.Err()

	mf.Reject(expectedErr)

	err1 := <-ch1
	err2 := <-ch2

	if !errors.Is(err1, expectedErr) || !errors.Is(err2, expectedErr) {
		t.Errorf("expected %v, got err1=%v, err2=%v", expectedErr, err1, err2)
	}

	// Test calling Err() after it's already rejected
	err3 := <-mf.Err()
	if !errors.Is(err3, expectedErr) {
		t.Errorf("expected %v, got err3=%v", expectedErr, err3)
	}
}
