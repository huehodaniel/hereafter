package hereafter

import (
	"errors"
)

// Future is the base interface representing a plain future, accepted by all Hereafter functions
type Future[T any] interface {
	// Value returns a channel that will receive the value of the future when it is ready
	// Value can be safely called multiple times, in multiple goroutines
	Value() <-chan T

	// Err returns a channel that will receive an error if the future fails
	// Err can be safely called multiple times, in multiple goroutines
	Err() <-chan error

	// Cancel will attempt to cancel the computation associated with the future, returning true if it was successful
	Cancel() bool
}

// FutureCancelled is the error returned by a cancelled future
var FutureCancelled = errors.New("future cancelled")

// ManualFuture is a future that exposes lower level resolve and reject methods, for full control over the future lifecycle
type ManualFuture[T any] interface {
	Future[T]

	// Resolve the future with the given value
	// If future was already finished, returns false and does nothing
	Resolve(value T) bool

	// Reject the future with the given error
	// If future was already finished, returns false and does nothing
	Reject(err error) bool
}

// Result is a basic type wrapping a computation result
type Result[T any] struct {
	Value T
	Err   error
}
