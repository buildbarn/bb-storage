package program

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/util"
)

// Routine that can be executed as part of a program. Routines may
// include web/gRPC servers, storage flushing processes or clients that
// repeatedly perform requests against a remote service.
//
// Each routine is capable of launching additional routines that either
// run as siblings, or as dependencies of the current routine and
// its siblings. Siblings are all terminated at the same time, while
// dependencies are only terminated after all of the siblings of the
// current routine have completed.
//
//	Root R (ctxR)
//	├── Sibling S1
//	├── Sibling S2
//	├── Dependency (ctxD)
//	│   ├── Sibling D1-S1
//	│   ├── Sibling D1-S2
//	│   └── Dependency (ctxD1D)
//	│       └── Sibling D1-D1-S1
//	└── Dependency (ctxD)
//	    ├── Sibling D2-S1
//	    └── Dependency (ctxD2D)
//	        └── Sibling D2-D1-S1
//
// In the graph above, the contexts are cancelled in the order as the
// numbers suggest, where 'D2-D1-S*' are terminated concurrently, by
// cancelling ctxD2D, as soon as their owning 'D2-S*' siblings have
// completed.
//
// 1. If any routine returns an error, ctxR is cancelled immediately.
// 2. When all Sn have returned, ctxD is cancelled.
// 3a. When all D1-Sn have returned, ctxD1D is cancelled.
// 3b. When all D2-Sn have returned, ctxD2D is cancelled.
// 4. When all routines have returned and nothing is running, R returns.
//
// Note that the siblingsGroup and dependenciesGroup arguments are only
// valid during the lifetime of the function. If they are stored for
// later use, the function must also be kept alive. This is done to
// protect against borrowing bugs where the wrong scope is used.
type Routine func(ctx context.Context, siblingsGroup, dependenciesGroup Group) error

// Group of routines. This interface can be used to launch additional
// routines.
type Group interface {
	Go(routine Routine)
}

// groupsRoot contains bookkeeping that is shared across all groups
// within the current program.
type groupsRoot struct {
	siblingsGroupsCount sync.WaitGroup
	errorLogger         util.ErrorLogger
}

// siblingsGroup is a group of routines that are all siblings with
// respect to each other.
type siblingsGroup struct {
	root *groupsRoot
	// A negative value indicates that the group has been completed and
	// no new routines are allowed.
	siblingsActive      atomic.Int32
	siblingsContext     context.Context
	siblingsCancel      context.CancelFunc
	dependenciesContext context.Context
	dependenciesCancel  context.CancelFunc
}

// newSiblingsGroup constructs a new siblingsGroup that contains exactly
// one routine. The caller MUST call Go() on it after creation
// to actually start execution of this routine.
func newSiblingsGroup(siblingsContext context.Context, root *groupsRoot) *siblingsGroup {
	siblingsContext, siblingsCancel := context.WithCancel(siblingsContext)
	dependenciesContext, dependenciesCancel := context.WithCancel(context.Background())
	sg := &siblingsGroup{
		root:                root,
		siblingsContext:     siblingsContext,
		siblingsCancel:      siblingsCancel,
		dependenciesContext: dependenciesContext,
		dependenciesCancel:  dependenciesCancel,
	}
	root.siblingsGroupsCount.Add(1)
	return sg
}

func (sg *siblingsGroup) Go(routine Routine) {
	if sg.siblingsActive.Add(1) < 0 {
		sg.siblingsActive.Add(-1)
		panic("Attempted to create a goroutine in a group that is already completed")
	}
	go func() {
		var contextDoneListenError func(msg string)
		if testing.Testing() {
			contextDoneListenError = func(msg string) {
				sg.root.errorLogger.Log(errors.New(msg))
			}
		} else {
			contextDoneListenError = func(msg string) {
				panic(msg)
			}
		}
		scopedCtx := newScopedContext(sg.siblingsContext, contextDoneListenError)
		err := routine(
			scopedCtx,
			&scopedGroup{group: sg, returned: scopedCtx.returned()},
			&scopedGroup{group: dependenciesGroup{siblingsGroup: sg}, returned: scopedCtx.returned()},
		)
		scopedCtx.markReturned()
		if err != nil {
			sg.root.errorLogger.Log(err)
		}

		if sg.siblingsActive.Add(-1) == 0 {
			if sg.siblingsActive.CompareAndSwap(0, math.MinInt32) {
				// This is the last sibling that terminated. We can now
				// safely terminate our dependencies. Also cancel the
				// siblingsContext if not already done.
				sg.siblingsCancel()
				sg.dependenciesCancel()
				sg.root.siblingsGroupsCount.Done()
			}
		}
	}()
}

type dependenciesGroup struct {
	siblingsGroup *siblingsGroup
}

func (dg dependenciesGroup) Go(routine Routine) {
	sg := dg.siblingsGroup
	if sg.siblingsActive.Load() < 0 {
		panic("Attempted to create a goroutine in a group that is already completed")
	}

	// Create a new siblings group, so that this newly spawned
	// routine can also have its own set of siblings.
	childSG := newSiblingsGroup(sg.dependenciesContext, sg.root)
	// Keep this siblings group alive at least until childSG should be
	// terminated.
	childSG.Go(func(ctx context.Context, siblingGroup, dependenciesGroup Group) error {
		<-childSG.siblingsContext.Done()
		return nil
	})
	childSG.Go(routine)
}

type scopedGroup struct {
	group    Group
	returned <-chan struct{}
}

func (sg *scopedGroup) done() bool {
	select {
	case <-sg.returned:
		return true
	default:
		return false
	}
}

func (sg *scopedGroup) Go(routine Routine) {
	if sg.done() {
		panic("Attempted to create a routine in a group provided by a function that has already returned")
	}
	sg.group.Go(routine)
}

type scopedContext struct {
	parentContext context.Context
	// parentDone is the Done channel of the parent context.
	parentDone <-chan struct{}
	// scopedDone is the return value of the Done method.
	scopedDone <-chan struct{}
	// returnedCh is set to true when the owning function has returned.
	returnedCh chan struct{}
	// doneListenerClosed is used to synchronize waits.
	doneListenerClosed chan struct{}
}

func newScopedContext(ctx context.Context, contextDoneListenError func(msg string)) *scopedContext {
	scopedDone := make(chan struct{})

	sc := &scopedContext{
		parentContext:      ctx,
		parentDone:         ctx.Done(),
		scopedDone:         scopedDone,
		returnedCh:         make(chan struct{}),
		doneListenerClosed: make(chan struct{}),
	}

	go func() {
		select {
		case <-sc.parentDone:
			close(scopedDone)
		case <-sc.returnedCh:
			// Best effort, check if anyone is still waiting on the done
			// channel. It is still possible to have a reference to the
			// channel and listen later, but checking for that would
			// lead to leaking a goroutine.
			select {
			case scopedDone <- struct{}{}:
				contextDoneListenError("Attempted to use done channel from a context provided by a function that has already been returned")
			default:
			}
			close(scopedDone)
		}
		close(sc.doneListenerClosed)
	}()
	return sc
}

func (sc *scopedContext) returned() <-chan struct{} {
	return sc.returnedCh
}

func (sc *scopedContext) markReturned() {
	select {
	case <-sc.parentDone:
		// Parent already done, which might be reason for returning.
		// Cannot blame anyone for waiting for the same context, so
		// this is a happy path.
	default:
		close(sc.returnedCh)
	}
	<-sc.doneListenerClosed
}

func (sc *scopedContext) Deadline() (deadline time.Time, ok bool) {
	select {
	case <-sc.returnedCh:
		panic("Attempted to access Deadline on a context provided by a function that has already returned")
	default:
		return sc.parentContext.Deadline()
	}
}

func (sc *scopedContext) Done() <-chan struct{} {
	select {
	case <-sc.returnedCh:
		panic("Attempted to access Done on a context provided by a function that has already returned")
	default:
		return sc.scopedDone
	}
}

func (sc *scopedContext) Err() error {
	select {
	case <-sc.returnedCh:
		panic("Attempted to access Err on a context provided by a function that has already returned")
	default:
		return sc.parentContext.Err()
	}
}

func (sc *scopedContext) Value(key any) any {
	select {
	case <-sc.returnedCh:
		panic("Attempted to access Value on a context provided by a function that has already returned")
	default:
		return sc.parentContext.Value(key)
	}
}

func run(ctx context.Context, errorLogger util.ErrorLogger, routine Routine) {
	root := groupsRoot{
		errorLogger: errorLogger,
	}
	sg := newSiblingsGroup(ctx, &root)
	sg.Go(routine)
	root.siblingsGroupsCount.Wait()
}
