package hereafter

import "context"

func GatherAll[T any](ctx context.Context, fs ...Future[T]) Future[[]T] {
	type holder struct {
		index int
		value T
		err   error
	}

	fsLen := len(fs)
	gf := newGoFuture[[]T](ctx)
	ch := make(chan holder, fsLen)

	for i, f := range fs {
		go func(ctx context.Context, i int, f Future[T]) {
			select {
			case <-ctx.Done():
				f.Cancel()
			case v := <-f.Value():
				ch <- holder{
					index: i,
					value: v,
				}
			case e := <-f.Err():
				ch <- holder{
					err: e,
				}
			}
		}(gf.ctx, i, f)
	}

	go func(ctx context.Context, ch <-chan holder) {
		value := make([]T, fsLen)

		for range fsLen {
			select {
			case <-ctx.Done():
				gf.Cancel()
				return
			case h := <-ch:
				if h.err != nil {
					gf.reject(h.err)
					return
				}
				value[h.index] = h.value
			}
		}
		gf.resolve(value)
	}(gf.ctx, ch)

	return gf
}
