package hereafter

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestGather2_Success(t *testing.T) {
	ctx := context.Background()
	m1 := Manual[int]()
	m2 := Manual[string]()

	f := Gather2(ctx, m1, m2)

	m1.Resolve(123)
	m2.Resolve("hello")

	select {
	case res := <-f.Value():
		if res.V1 != 123 || res.V2 != "hello" {
			t.Errorf("expected {123, hello}, got %+v", res)
		}
	case err := <-f.Err():
		t.Errorf("expected no error, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGather2_Error(t *testing.T) {
	ctx := context.Background()
	m1 := Manual[int]()
	m2 := Manual[string]()

	f := Gather2(ctx, m1, m2)

	expectedErr := errors.New("fail")
	m1.Reject(expectedErr)

	select {
	case v := <-f.Value():
		t.Errorf("expected error, got value %+v", v)
	case err := <-f.Err():
		if !errors.Is(err, expectedErr) {
			t.Errorf("expected error %v, got %v", expectedErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGather3_Success(t *testing.T) {
	ctx := context.Background()
	m1 := Manual[int]()
	m2 := Manual[string]()
	m3 := Manual[bool]()

	f := Gather3(ctx, m1, m2, m3)

	m1.Resolve(1)
	m2.Resolve("2")
	m3.Resolve(true)

	select {
	case res := <-f.Value():
		if res.V1 != 1 || res.V2 != "2" || res.V3 != true {
			t.Errorf("got %+v", res)
		}
	case err := <-f.Err():
		t.Errorf("got error %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGather3_Error(t *testing.T) {
	ctx := context.Background()
	m1 := Manual[int]()
	m2 := Manual[string]()
	m3 := Manual[bool]()

	f := Gather3(ctx, m1, m2, m3)

	expectedErr := errors.New("fail")
	m2.Reject(expectedErr)

	select {
	case v := <-f.Value():
		t.Errorf("got value %+v", v)
	case err := <-f.Err():
		if !errors.Is(err, expectedErr) {
			t.Errorf("got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGather4_Success(t *testing.T) {
	ctx := context.Background()
	m1 := Manual[int]()
	m2 := Manual[int]()
	m3 := Manual[int]()
	m4 := Manual[int]()

	f := Gather4(ctx, m1, m2, m3, m4)

	m1.Resolve(1)
	m2.Resolve(2)
	m3.Resolve(3)
	m4.Resolve(4)

	select {
	case res := <-f.Value():
		if res.V1 != 1 || res.V2 != 2 || res.V3 != 3 || res.V4 != 4 {
			t.Errorf("got %+v", res)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGather5_Success(t *testing.T) {
	ctx := context.Background()
	m1 := Manual[int]()
	m2 := Manual[int]()
	m3 := Manual[int]()
	m4 := Manual[int]()
	m5 := Manual[int]()

	f := Gather5(ctx, m1, m2, m3, m4, m5)

	m1.Resolve(1)
	m2.Resolve(2)
	m3.Resolve(3)
	m4.Resolve(4)
	m5.Resolve(5)

	select {
	case res := <-f.Value():
		if res.V1 != 1 || res.V2 != 2 || res.V3 != 3 || res.V4 != 4 || res.V5 != 5 {
			t.Errorf("got %+v", res)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestGather_Cancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	m1 := Manual[int]()
	m2 := Manual[int]()

	f := Gather2(ctx, m1, m2)

	cancel()

	select {
	case err := <-f.Err():
		if !errors.Is(err, context.Canceled) && !errors.Is(err, FutureCancelled) {
			t.Errorf("expected context.Canceled or FutureCancelled, got %v", err)
		}
	case v := <-f.Value():
		t.Errorf("got value %+v", v)
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}
