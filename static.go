package hereafter

// Future implementation that returns a constant value
type valueFuture[T any] struct {
	value T
}

func (v *valueFuture[T]) Value() <-chan T {
	ch := make(chan T, 1)
	ch <- v.value
	close(ch)
	return ch
}

func (v *valueFuture[T]) Err() <-chan error {
	ch := make(chan error, 1)
	return ch
}

func (v *valueFuture[T]) Cancel() bool {
	return false
}

func NewFromValue[T any](value T) Future[T] {
	return &valueFuture[T]{value}
}

// Future implementation that returns an error
type errorFuture[T any] struct {
	err error
}

func (v *errorFuture[T]) Value() <-chan T {
	ch := make(chan T, 1)
	return ch
}

func (v *errorFuture[T]) Err() <-chan error {
	ch := make(chan error, 1)
	ch <- v.err
	close(ch)
	return ch
}

func (v *errorFuture[T]) Cancel() bool {
	return false
}

func NewFromError[T any](err error) Future[T] {
	return &errorFuture[T]{err}
}
