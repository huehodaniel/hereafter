package hereafter

import (
	"sync/atomic"
)

const (
	manualFutureProgress = iota
	manualFutureSuccess
	manualFutureError
	manualFutureCancelled
)

// ManualFuture implementation that allows to resolve or reject the future manually
type manualFuture[T any] struct {
	result    Result[T]
	finished  atomic.Int32
	finishSig chan struct{}
}

func (m *manualFuture[T]) Value() <-chan T {
	ch := make(chan T, 1)

	if m.finished.Load() == manualFutureSuccess {
		ch <- m.result.Value
		return ch
	}

	go func() {
		<-m.finishSig
		if m.finished.Load() == manualFutureSuccess {
			ch <- m.result.Value
			close(ch)
		}
	}()

	return ch
}

func (m *manualFuture[T]) Err() <-chan error {
	ch := make(chan error, 1)

	if state := m.finished.Load(); state == manualFutureError || state == manualFutureCancelled {
		ch <- m.result.Err
		return ch
	}

	go func() {
		<-m.finishSig
		if state := m.finished.Load(); state == manualFutureError || state == manualFutureCancelled {
			ch <- m.result.Err
			close(ch)
		}
	}()

	return ch
}

func (m *manualFuture[T]) Cancel() bool {
	if m.finished.CompareAndSwap(manualFutureProgress, manualFutureCancelled) {
		m.result.Err = FutureCancelled
		close(m.finishSig)
		return true
	}

	return false
}

func (m *manualFuture[T]) Resolve(value T) bool {
	if m.finished.CompareAndSwap(manualFutureProgress, manualFutureSuccess) {
		m.result.Value = value
		close(m.finishSig)
		return true
	}

	return false
}

func (m *manualFuture[T]) Reject(err error) bool {
	if m.finished.CompareAndSwap(manualFutureProgress, manualFutureError) {
		m.result.Err = err
		close(m.finishSig)
		return true
	}

	return false
}

func Manual[T any]() ManualFuture[T] {
	return &manualFuture[T]{finishSig: make(chan struct{})}
}
