package hereafter

import (
	"context"
)

type ThenFunc[I, O any] func(context.Context, I) (O, error)

func Then[I, O any](ctx context.Context, f Future[I], fn ThenFunc[I, O]) Future[O] {
	res := Manual[O]()

	go func(ctx context.Context, f Future[I]) {
		select {
		case <-ctx.Done():
			res.Cancel()
		case <-f.Err():
			// Chain function will never be called if f.Err() is received
			res.Cancel()
		case v := <-f.Value():
			vv, err := fn(ctx, v)
			if err != nil {
				res.Reject(err)
			} else {
				res.Resolve(vv)
			}
		}
	}(ctx, f)

	return res
}

func WhenResolved[I, O any](ctx context.Context, f Future[I], fn ThenFunc[I, O]) Future[O] {
	return Then(ctx, f, fn)
}

type WhenRejectedFunc[T any] func(context.Context, error) (T, error)

func WhenRejected[I, O any](ctx context.Context, f Future[I], fn WhenRejectedFunc[O]) Future[O] {
	res := Manual[O]()

	go func(ctx context.Context, f Future[I]) {
		select {
		case <-ctx.Done():
			res.Cancel()
		case e := <-f.Err():
			vv, err := fn(ctx, e)
			if err != nil {
				res.Reject(err)
			} else {
				res.Resolve(vv)
			}
		case <-f.Value():
			// Chain function will never be called if f.Value() is received
			res.Cancel()
		}
	}(ctx, f)

	return res
}

type WhenFinishedFunc[I, O any] func(context.Context, I, error) (O, error)

func zeroOf[T any]() T {
	var zero T
	return zero
}

func WhenFinished[I, O any](ctx context.Context, f Future[I], fn WhenFinishedFunc[I, O]) Future[O] {
	res := Manual[O]()

	go func(ctx context.Context, f Future[I]) {
		select {
		case <-ctx.Done():
			res.Cancel()
		case e := <-f.Err():
			vv, err := fn(ctx, zeroOf[I](), e)
			if err != nil {
				res.Reject(err)
			} else {
				res.Resolve(vv)
			}
		case v := <-f.Value():
			vv, err := fn(ctx, v, nil)
			if err != nil {
				res.Reject(err)
			} else {
				res.Resolve(vv)
			}
		}
	}(ctx, f)

	return res
}
