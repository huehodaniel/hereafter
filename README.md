# Hereafter: Futures in Go

_Futures are an antipattern in Go, use channels_ - /r/golang

Hereafter implements future-like objects in Go, while keeping compatible with selects and channels.

_**DISCLAIMER:**_ you probably should not use this library. Partly because it's largely untested in any real-world projects, partly because
the test suites were vibe-coded with the JetBrains Junie AI assistant, partly because most of the actual code was not vibe-coded, so there is a very
good chance that there are a bunch of concurrency bugs, lovingly made by man.

_**SUGGESTION:**_ You probably should use this library to piss off your colleagues, though, specially if they think Go channels are great actually.

## In a glance

Hereafter wraps common patterns for using channels in a future-like object:

```go
    ctx := context.Background()
    f := hereafter.Go(ctx, func(ctx context.Context) (int, error) {
        return 123, nil
    })
    
    select {
    case v := <-f.Value():
        fmt.Println(v) // prints 123
    case e := <-f.Err():
        fmt.Println(e)
    case <-time.After(10 * time.Second):
        fmt.Println("timeout")
        f.Cancel()
    }
```

While still compatible with channels, it also provides some additional features:
- Chaining results
- Handling errors/cancellations in an uniform way
- Unlike channels, futures can be polled repeatedly, and in parallel, safely

## Usage by exemple

Creating a direct value:

```go
    // Creates a already resolved future
    f := hereafter.NewFromValue(123)
    select {
    // Value() returns a channel that will receive the future's value when it's resolved
    // This is the main, intented way to use Hereafter
    case v := <-f.Value():
        fmt.Println(v) // prints 123
    }
```

Creating a future from a function:

```go
    ctx := context.Background()
    // Go creates a future that will resolve once the goroutine returns
    f := hereafter.Go(ctx, func(ctx context.Context) (int, error) {
        time.Sleep(10 * time.Second)
        return 123, nil
    })
    
    // You can use Value() for polling the future's value, or Err() for the error
    // Each call to Value() or Err() returns a new channel to correctly notify completion
    // hereafter ensures that the future is resolved or rejected only once
    go func() {
        for {
            select {
            case v := <-f.Value():
                fmt.Println(v)
            case e := <-f.Err():
                fmt.Println(e)
            case <-time.After(30 * time.Second):
                return
            }
        }
    }()
    
    for {
        select {
        case v := <-f.Value():
            fmt.Println(v)
        case e := <-f.Err():
            fmt.Println(e)
        }
    }
```

Combining futures:

```go
    f1 := hereafter.NewFromValue(123)
    f2 := hereafter.NewFromValue("four five six")
    ctx := context.Background()

    // Combine combines two futures into a new future that will resolve when both of them do,
    // or reject when either one of them rejects first
    f := hereafter.Gather2(ctx, f1, f2)
    select {
    case v := <-f.Value():
        fmt.Println(v.V1) // prints 123
        fmt.Println(v.V2) // prints four five six
    }
    // The gather operation is available for 2 to 5 futures, as Gather[2,3,4,5], for combining heterogeneous futures
    
    // For homogeneous futures, GatherAll can be used to combine them into a slice
    // They will be available in the same order as they were passed to GatherAll
    g := hereafter.GatherAll(ctx, f1, hereafter.NewFromValue(789))
    select {
    case v := <-g.Value():
        fmt.Println(v) // prints [123 789]
    }
    
    // You are free to use untyped values as well for heterogeneous futures
    anyFuture := hereafter.NewFromValue[any]
    h := hereafter.GatherAll(anyFuture(123), anyFuture("abc"))
    select {
    case v := <-h.Value():
        fmt.Println(v) // prints [123 abc]
    }
```

Racing futures:
```go
    // Just do it like you would with plain channels
    f1 := hereafter.Go(...)
    f2 := hereafter.Go(...)
    // Cancel is a noop if the future is already finished
    defer f1.Cancel()
    defer f2.Cancel()
    
    select {
    case v := <-f1.Value():
        fmt.Println(v)
    case v := <-f2.Value():
        fmt.Println(v)    
    }
```

Handling cancellation:
```go
    ctx, cancel := context.WithCancel(context.Background())
    // Creating a future with hereafter.Go will create a child context from the parent one
    // with it's own cancellation - however you can still cancel the parent context to cancel the future
    f1 := hereafter.Go(ctx, func(ctx context.Context) (int, error) {
        select {
        case <-ctx.Done():
            // either the parent or the child (future) context was cancelled
            // if the future was cancelled, the cause will be hereafter.FutureCanceled
            return 0, context.Cause(ctx)
        default:
            return 123, nil
        }
    }
    
    // either works - hereafter.Cancel will detect if the future was already finished or already cancelled
    // through the parent context
    cancel()
    f1.Cancel())
    
    select {
    case v := <-f1.Value():
        fmt.Println(v) // won't run
    case e := <-f1.Err():
        fmt.Println(e) // prints context.Canceled
    }
```

Chaining futures:
```go
    f1 := hereafter.Go(ctx, func(ctx context.Context) (int, error) {
        return 2, nil    
    })
    
    // You can chain futures together by calling Then() on the future you want to chain to
    // It will return a new future that will start running once the previous one is resolved
    // Notice that you are forced to use the same parent context for both futures
    f2 := hereafter.Then(ctx, f1, func(ctx context.Context, v int) (string, error) {
        return fmt.Sprintf("result: %d", v), nil
    })
    // Then is also available as WhenResolved
    
    // To execute a function when a future is rejected, use WhenRejected
    // instead - it will return a new future that will start running once the previous one
    // is rejected
    f3 := hereafter.WhenRejected(ctx, f1, func(ctx context.Context, err error) (string, error) {
        return fmt.Sprintf("error: %s", err), nil
    })
    
    // If you want to always run a function when a future is finished, you can use WhenFinished -
    // it will run the function regardless of the future's state, receiving both value and error
    f4 := hereafter.WhenFinished(ctx, f1, func(ctx context.Context, v int, err error) (string, error) {
        if err != nil {
            return fmt.Sprintf("error: %s", err), nil
        }
        return fmt.Sprintf("result: %d", v), nil
    })
```

Creating a manually resolved future:

```go
    // Creates a empty future
    // You probably should not use this, but it's here if you need it
    f := hereafter.Manual[int]()

    if rand.Float64() < 0.5 {
        // Manually resolves the future
        // Available also as SetValue()
        f.Resolve(123)
    } else {
        // Manually rejects the future
        // Available also as SetErr()
        f.Reject(errors.New("something went wrong"))
    }
    
    select {
    case v := <-f.Value():
        fmt.Println(v) // prints 123
    case e := <-f.Err():
        fmt.Println(e) // prints "something went wrong"
    }
```
