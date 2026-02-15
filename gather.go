package hereafter

import (
	"context"
)

type GatherResult2[V1, V2 any] struct {
	V1 V1
	V2 V2
}

func startGather2[V1, V2 any](ctx context.Context, f1 Future[V1], f2 Future[V2]) *goFuture[GatherResult2[V1, V2]] {
	f := newGoFuture[GatherResult2[V1, V2]](ctx)

	go func(ctx context.Context) {
		var doneV1, doneV2 bool
		var v1 V1
		var v2 V2

		for !doneV1 || !doneV2 {
			select {
			case <-ctx.Done():
				f1.Cancel()
				f2.Cancel()
				f.reject(ctx.Err())
				return
			case v := <-f1.Value():
				v1 = v
				doneV1 = true
			case e := <-f1.Err():
				f2.Cancel()
				f.reject(e)
				return
			case v := <-f2.Value():
				v2 = v
				doneV2 = true
			case e := <-f2.Err():
				f1.Cancel()
				f.reject(e)
				return
			}
		}

		f.resolve(GatherResult2[V1, V2]{V1: v1, V2: v2})
	}(f.ctx)

	return f
}

// Gather2 receives two futures and returns a future of their combined values.
// The future is either resolved when all given futures are resolved
// or rejected as soon as any of them is rejected.
func Gather2[V1, V2 any](ctx context.Context, f1 Future[V1], f2 Future[V2]) Future[GatherResult2[V1, V2]] {
	return startGather2(ctx, f1, f2)
}

type GatherResult3[V1, V2, V3 any] struct {
	V1 V1
	V2 V2
	V3 V3
}

func startGather3[V1, V2, V3 any](ctx context.Context, f1 Future[V1], f2 Future[V2], f3 Future[V3]) *goFuture[GatherResult3[V1, V2, V3]] {
	f := newGoFuture[GatherResult3[V1, V2, V3]](ctx)

	go func(ctx context.Context) {
		var doneV1, doneV2, doneV3 bool
		var v1 V1
		var v2 V2
		var v3 V3

		for !doneV1 || !doneV2 || !doneV3 {
			select {
			case <-ctx.Done():
				f1.Cancel()
				f2.Cancel()
				f3.Cancel()
				f.reject(ctx.Err())
				return
			case v := <-f1.Value():
				v1 = v
				doneV1 = true
			case e := <-f1.Err():
				f2.Cancel()
				f3.Cancel()
				f.reject(e)
				return
			case v := <-f2.Value():
				v2 = v
				doneV2 = true
			case e := <-f2.Err():
				f1.Cancel()
				f3.Cancel()
				f.reject(e)
				return
			case v := <-f3.Value():
				v3 = v
				doneV3 = true
			case e := <-f3.Err():
				f1.Cancel()
				f2.Cancel()
				f.reject(e)
				return
			}
		}

		f.resolve(GatherResult3[V1, V2, V3]{V1: v1, V2: v2, V3: v3})
	}(f.ctx)

	return f
}

// Gather3 receives three futures and returns a future of their combined values.
// The future is either resolved when all given futures are resolved
// or rejected as soon as any of them is rejected.
func Gather3[V1, V2, V3 any](ctx context.Context, f1 Future[V1], f2 Future[V2], f3 Future[V3]) Future[GatherResult3[V1, V2, V3]] {
	return startGather3(ctx, f1, f2, f3)
}

type GatherResult4[V1, V2, V3, V4 any] struct {
	V1 V1
	V2 V2
	V3 V3
	V4 V4
}

func startGather4[V1, V2, V3, V4 any](ctx context.Context, f1 Future[V1], f2 Future[V2], f3 Future[V3], f4 Future[V4]) *goFuture[GatherResult4[V1, V2, V3, V4]] {
	f := newGoFuture[GatherResult4[V1, V2, V3, V4]](ctx)

	go func(ctx context.Context) {
		var doneV1, doneV2, doneV3, doneV4 bool
		var v1 V1
		var v2 V2
		var v3 V3
		var v4 V4

		for !doneV1 || !doneV2 || !doneV3 || !doneV4 {
			select {
			case <-ctx.Done():
				f1.Cancel()
				f2.Cancel()
				f3.Cancel()
				f4.Cancel()
				f.reject(ctx.Err())
				return
			case v := <-f1.Value():
				v1 = v
				doneV1 = true
			case e := <-f1.Err():
				f2.Cancel()
				f3.Cancel()
				f4.Cancel()
				f.reject(e)
				return
			case v := <-f2.Value():
				v2 = v
				doneV2 = true
			case e := <-f2.Err():
				f1.Cancel()
				f3.Cancel()
				f4.Cancel()
				f.reject(e)
				return
			case v := <-f3.Value():
				v3 = v
				doneV3 = true
			case e := <-f3.Err():
				f1.Cancel()
				f2.Cancel()
				f4.Cancel()
				f.reject(e)
				return
			case v := <-f4.Value():
				v4 = v
				doneV4 = true
			case e := <-f4.Err():
				f1.Cancel()
				f2.Cancel()
				f3.Cancel()
				f.reject(e)
				return
			}
		}

		f.resolve(GatherResult4[V1, V2, V3, V4]{V1: v1, V2: v2, V3: v3, V4: v4})
	}(f.ctx)

	return f
}

// Gather4 receives four futures and returns a future of their combined values.
// The future is either resolved when all given futures are resolved
// or rejected as soon as any of them is rejected.
func Gather4[V1, V2, V3, V4 any](ctx context.Context, f1 Future[V1], f2 Future[V2], f3 Future[V3], f4 Future[V4]) Future[GatherResult4[V1, V2, V3, V4]] {
	return startGather4(ctx, f1, f2, f3, f4)
}

type GatherResult5[V1, V2, V3, V4, V5 any] struct {
	V1 V1
	V2 V2
	V3 V3
	V4 V4
	V5 V5
}

func startGather5[V1, V2, V3, V4, V5 any](ctx context.Context, f1 Future[V1], f2 Future[V2], f3 Future[V3], f4 Future[V4], f5 Future[V5]) *goFuture[GatherResult5[V1, V2, V3, V4, V5]] {
	f := newGoFuture[GatherResult5[V1, V2, V3, V4, V5]](ctx)

	go func(ctx context.Context) {
		var doneV1, doneV2, doneV3, doneV4, doneV5 bool
		var v1 V1
		var v2 V2
		var v3 V3
		var v4 V4
		var v5 V5

		for !doneV1 || !doneV2 || !doneV3 || !doneV4 || !doneV5 {
			select {
			case <-ctx.Done():
				f1.Cancel()
				f2.Cancel()
				f3.Cancel()
				f4.Cancel()
				f5.Cancel()
				f.reject(ctx.Err())
				return
			case v := <-f1.Value():
				v1 = v
				doneV1 = true
			case e := <-f1.Err():
				f2.Cancel()
				f3.Cancel()
				f4.Cancel()
				f5.Cancel()
				f.reject(e)
				return
			case v := <-f2.Value():
				v2 = v
				doneV2 = true
			case e := <-f2.Err():
				f1.Cancel()
				f3.Cancel()
				f4.Cancel()
				f5.Cancel()
				f.reject(e)
				return
			case v := <-f3.Value():
				v3 = v
				doneV3 = true
			case e := <-f3.Err():
				f1.Cancel()
				f2.Cancel()
				f4.Cancel()
				f5.Cancel()
				f.reject(e)
				return
			case v := <-f4.Value():
				v4 = v
				doneV4 = true
			case e := <-f4.Err():
				f1.Cancel()
				f2.Cancel()
				f3.Cancel()
				f5.Cancel()
				f.reject(e)
				return
			case v := <-f5.Value():
				v5 = v
				doneV5 = true
			case e := <-f5.Err():
				f1.Cancel()
				f2.Cancel()
				f3.Cancel()
				f4.Cancel()
				f.reject(e)
				return
			}
		}

		f.resolve(GatherResult5[V1, V2, V3, V4, V5]{V1: v1, V2: v2, V3: v3, V4: v4, V5: v5})
	}(f.ctx)

	return f
}

// Gather5 receives five futures and returns a future of their combined values.
// The future is either resolved when all given futures are resolved
// or rejected as soon as any of them is rejected.
func Gather5[V1, V2, V3, V4, V5 any](ctx context.Context, f1 Future[V1], f2 Future[V2], f3 Future[V3], f4 Future[V4], f5 Future[V5]) Future[GatherResult5[V1, V2, V3, V4, V5]] {
	return startGather5(ctx, f1, f2, f3, f4, f5)
}
