package hereafter

import (
	"context"
	"sync/atomic"
)

const (
	goFutureProgress = iota
	goFutureSuccess
	goFutureError
	goFutureCancelled
)

// Basic future implementation used by hereafter.Go and friends
// goFuture is intended to be resolved or rejected only once by a single goroutine, therefore, it does not
// use mutexes or channels to synchronize access - this is also why it does _not_ implement the ManualFuture interface
type goFuture[T any] struct {
	result    Result[T]
	finished  atomic.Int32
	finishSig chan struct{}

	ctx    context.Context
	cancel context.CancelCauseFunc
}

func (g *goFuture[T]) Value() <-chan T {
	ch := make(chan T, 1)

	if g.finished.Load() == goFutureSuccess {
		ch <- g.result.Value
		return ch
	}

	go func() {
		<-g.finishSig
		if g.finished.Load() == goFutureSuccess {
			ch <- g.result.Value
			close(ch)
		}
	}()

	return ch
}

func (g *goFuture[T]) Err() <-chan error {
	ch := make(chan error, 1)

	if state := g.finished.Load(); state == goFutureError || state == goFutureCancelled {
		ch <- g.result.Err
		return ch
	}

	go func() {
		<-g.finishSig
		if state := g.finished.Load(); state == goFutureError || state == goFutureCancelled {
			ch <- g.result.Err
			close(ch)
		}
	}()

	return ch
}

func (g *goFuture[T]) Cancel() bool {
	if g.finished.CompareAndSwap(goFutureProgress, goFutureCancelled) {
		g.result.Err = FutureCancelled
		close(g.finishSig)
		g.cancel(FutureCancelled)
		return true
	}

	return false
}

func (g *goFuture[T]) resolve(value T) {
	if g.finished.CompareAndSwap(goFutureProgress, goFutureSuccess) {
		g.result.Value = value
		close(g.finishSig)
		return
	} else if g.finished.Load() == goFutureCancelled {
		// no problem when the future was canceled or rejected
		return
	}

	// probable bug in future implementation
	panic("future already finished")
}

func (g *goFuture[T]) reject(err error) {
	if g.finished.CompareAndSwap(goFutureProgress, goFutureError) {
		g.result.Err = err
		close(g.finishSig)
		return
	} else if g.finished.Load() == goFutureCancelled {
		// no problem when the future was canceled or resolved
		return
	}

	// probable bug in future implementation
	panic("future already finished")
}

func newGoFuture[T any](ctx context.Context) *goFuture[T] {
	future := &goFuture[T]{
		finishSig: make(chan struct{}),
	}

	ctx, cancel := context.WithCancelCause(ctx)
	context.AfterFunc(ctx, func() {
		future.Cancel()
	})

	future.ctx = ctx
	future.cancel = cancel
	return future
}

// Go creates a new future that will be resolved with the result of the given function. The function will be executed in a separate goroutine.
func Go[T any](ctx context.Context, fn func(ctx context.Context) (T, error)) Future[T] {
	future := newGoFuture[T](ctx)

	go func() {
		value, err := fn(future.ctx)
		if err != nil {
			future.reject(err)
		} else {
			future.resolve(value)
		}
	}()

	return future
}
