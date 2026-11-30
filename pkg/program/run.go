package program

import (
	"context"
	"math"
	"sync"
	"sync/atomic"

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
		returned := &atomic.Bool{}
		err := routine(
			sg.siblingsContext,
			&scopedGroup{group: sg, returned: returned},
			&scopedGroup{group: dependenciesGroup{siblingsGroup: sg}, returned: returned},
		)
		returned.Store(true)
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
	returned *atomic.Bool
}

func (sg *scopedGroup) Go(routine Routine) {
	if sg.returned.Load() {
		panic("Attempted to create a routine in a group provided by a function that has already returned")
	}
	sg.group.Go(routine)
}

func run(ctx context.Context, errorLogger util.ErrorLogger, routine Routine) {
	root := groupsRoot{
		errorLogger: errorLogger,
	}
	sg := newSiblingsGroup(ctx, &root)
	sg.Go(routine)
	root.siblingsGroupsCount.Wait()
}
