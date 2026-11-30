package program_test

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/stretchr/testify/require"
)

type testFixture struct {
	resultRoot     <-chan error
	cancelRoot     context.CancelFunc
	ctxSib         context.Context
	ctxSibSib      context.Context
	ctxSibDep      context.Context
	ctxDep         context.Context
	ctxDepSib      context.Context
	ctxDepDep      context.Context
	ctxDep2        context.Context
	ctxDep2Dep     context.Context
	releaseSib     func()
	releaseSibSib  func()
	releaseSibDep  func()
	releaseDep     func()
	releaseDepSib  func()
	releaseDepDep  func()
	releaseDep2    func()
	releaseDep2Dep func()
}

// newTestFixture constructs a testFixture where all but the named
// routines are started according to the graph below.
//
//	Root
//	├── Sibling (sib)
//	│   ├── Sibling (sib-sib)
//	│   └── Dependency (sib-dep)
//	├── Dependency (dep)
//	│   ├── Sibling (dep-sib)
//	│   └── Dependency (dep-dep)
//	└── Dependency (dep2)
//	    └── Dependency (dep2-dep)
//
// Because siblings do not have a hierarchy, the actual termination
// graph is different:
//
//	Root
//	├── Sibling (sib)
//	├── Sibling (sib-sib)
//	├── Dependency (sib-dep)
//	├── Dependency (dep)
//	│   ├── Sibling (dep-sib)
//	│   └── Dependency (dep-dep)
//	└── Dependency (dep2)
//	    └── Dependency (dep2-dep)
func newTestFixture(t *testing.T, wantedRoutines ...string) *testFixture {
	ctxOutsideTestScope, cancelOutsideTestScope := context.WithCancel(context.Background())
	ctxRoot, cancelRoot := context.WithCancel(t.Context())
	resultRoot := make(chan error)
	releaseChSib := make(chan struct{}, 10)
	releaseChSibSib := make(chan struct{}, 10)
	releaseChSibDep := make(chan struct{}, 10)
	releaseChDep := make(chan struct{}, 10)
	releaseChDepSib := make(chan struct{}, 10)
	releaseChDepDep := make(chan struct{}, 10)
	releaseChDep2 := make(chan struct{}, 10)
	releaseChDep2Dep := make(chan struct{}, 10)
	fixture := &testFixture{
		resultRoot:     resultRoot,
		cancelRoot:     cancelRoot,
		ctxSib:         ctxOutsideTestScope,
		ctxSibSib:      ctxOutsideTestScope,
		ctxSibDep:      ctxOutsideTestScope,
		ctxDep:         ctxOutsideTestScope,
		ctxDepSib:      ctxOutsideTestScope,
		ctxDepDep:      ctxOutsideTestScope,
		ctxDep2:        ctxOutsideTestScope,
		ctxDep2Dep:     ctxOutsideTestScope,
		releaseSib:     func() { releaseChSib <- struct{}{} },
		releaseSibSib:  func() { releaseChSibSib <- struct{}{} },
		releaseSibDep:  func() { releaseChSibDep <- struct{}{} },
		releaseDep:     func() { releaseChDep <- struct{}{} },
		releaseDepSib:  func() { releaseChDepSib <- struct{}{} },
		releaseDepDep:  func() { releaseChDepDep <- struct{}{} },
		releaseDep2:    func() { releaseChDep2 <- struct{}{} },
		releaseDep2Dep: func() { releaseChDep2Dep <- struct{}{} },
	}
	go func() {
		resultRoot <- program.RunLocal(ctxRoot, func(ctx context.Context, siblingGroup, dependenciesGroup program.Group) error {
			if slices.Contains(wantedRoutines, "sib") {
				siblingGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					fixture.ctxSib = ctx
					if slices.Contains(wantedRoutines, "sib-sib") {
						siblingsGroup.Go(func(ctx context.Context, _, _ program.Group) error {
							fixture.ctxSibSib = ctx
							<-releaseChSibSib
							return nil
						})
					}
					if slices.Contains(wantedRoutines, "sib-dep") {
						dependenciesGroup.Go(func(ctx context.Context, _, _ program.Group) error {
							fixture.ctxSibDep = ctx
							<-releaseChSibDep
							return nil
						})
					}
					<-releaseChSib
					return nil
				})
			}
			if slices.Contains(wantedRoutines, "dep") {
				dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					fixture.ctxDep = ctx
					if slices.Contains(wantedRoutines, "dep-sib") {
						siblingsGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
							fixture.ctxDepSib = ctx
							<-releaseChDepSib
							return nil
						})
					}
					if slices.Contains(wantedRoutines, "dep-dep") {
						dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
							fixture.ctxDepDep = ctx
							<-releaseChDepDep
							return nil
						})
					}
					<-releaseChDep
					return nil
				})
			}
			if slices.Contains(wantedRoutines, "dep2") {
				dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					fixture.ctxDep2 = ctx
					if slices.Contains(wantedRoutines, "dep2-dep") {
						dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
							fixture.ctxDep2Dep = ctx
							<-releaseChDep2Dep
							return nil
						})
					}
					<-releaseChDep2
					return nil
				})
			}
			return nil
		})
	}()
	synctest.Wait()
	require.NoError(t, fixture.ctxSib.Err())
	require.NoError(t, fixture.ctxSibSib.Err())
	require.NoError(t, fixture.ctxSibDep.Err())
	require.NoError(t, fixture.ctxDep.Err())
	require.NoError(t, fixture.ctxDepSib.Err())
	require.NoError(t, fixture.ctxDepDep.Err())
	require.NoError(t, fixture.ctxDep2.Err())
	require.NoError(t, fixture.ctxDep2Dep.Err())
	cancelOutsideTestScope()
	return fixture
}

func (f *testFixture) terminate() error {
	f.releaseSib()
	f.releaseSibSib()
	f.releaseSibDep()
	f.releaseDep()
	f.releaseDepSib()
	f.releaseDepDep()
	f.releaseDep2()
	f.releaseDep2Dep()
	<-f.ctxSib.Done()
	<-f.ctxSibSib.Done()
	<-f.ctxSibDep.Done()
	<-f.ctxDep.Done()
	<-f.ctxDepSib.Done()
	<-f.ctxDepDep.Done()
	<-f.ctxDep2.Done()
	<-f.ctxDep2Dep.Done()
	return <-f.resultRoot
}

func TestGroupTermination(t *testing.T) {
	t.Run("DependenciesCancelledAfterSiblingRoutinesFinish", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newTestFixture(t, "sib", "dep")

			f.releaseSib()
			<-f.ctxSib.Done()
			<-f.ctxDep.Done()

			require.NoError(t, f.terminate())
		})
	})

	t.Run("DependenciesAliveWhileSiblingsLeft", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newTestFixture(t, "sib", "sib-sib", "dep")

			f.releaseSib()
			synctest.Wait()
			require.NoError(t, f.ctxDep.Err())

			f.releaseSibSib()
			<-f.ctxSib.Done()
			<-f.ctxDep.Done()

			require.NoError(t, f.terminate())
		})
		synctest.Test(t, func(t *testing.T) {
			f := newTestFixture(t, "sib", "sib-sib", "dep")

			f.releaseSibSib()
			synctest.Wait()
			require.NoError(t, f.ctxSib.Err())

			f.releaseSib()
			<-f.ctxSib.Done()
			<-f.ctxDep.Done()

			require.NoError(t, f.terminate())
		})
	})

	t.Run("CancellingContextOnlyAffectsSiblings", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newTestFixture(t, "sib", "sib-sib", "sib-dep", "dep", "dep-sib", "dep-dep")

			f.cancelRoot()
			<-f.ctxSib.Done()
			<-f.ctxSibSib.Done()
			synctest.Wait()
			require.NoError(t, f.ctxSibDep.Err())
			require.NoError(t, f.ctxDep.Err())
			require.NoError(t, f.ctxDepSib.Err())
			require.NoError(t, f.ctxDepDep.Err())

			require.NoError(t, f.terminate())
		})
	})

	t.Run("CancellingDependenciesInOrder", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newTestFixture(t, "sib", "dep", "dep-dep")

			f.cancelRoot()
			synctest.Wait()
			require.NoError(t, f.ctxDep.Err())
			require.NoError(t, f.ctxDepDep.Err())

			f.releaseSib()
			<-f.ctxDep.Done()
			synctest.Wait()
			require.NoError(t, f.ctxDepDep.Err())

			f.releaseDep()
			<-f.ctxDepDep.Done()

			require.NoError(t, f.terminate())
		})
	})

	t.Run("DependencyReturnDoesNotShutdown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newTestFixture(t, "sib", "dep", "dep-dep")

			f.releaseDep()
			// References propagated back from dep-dep to sib should
			// still be valid even if all dep routines return. One
			// example is if a reference from dep-dep is propagated back
			// two levels to sib.
			synctest.Wait()
			require.NoError(t, f.ctxDepDep.Err())

			f.releaseSib()
			<-f.ctxDep.Done()
			// dep already released, so dep-dep should shutdown.
			<-f.ctxDepDep.Done()

			require.NoError(t, f.terminate())
		})
	})

	t.Run("IndependentDependencies", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Multiple dependencies should shutdown independently.
			f := newTestFixture(t, "sib", "dep", "dep-dep", "dep2", "dep2-dep")

			f.releaseSib()
			<-f.ctxDep.Done()
			<-f.ctxDep2.Done()
			synctest.Wait()
			require.NoError(t, f.ctxDepDep.Err())
			require.NoError(t, f.ctxDep2Dep.Err())

			// Releasing dep should shutdown dep-dep, but since dep2 is
			// independent, dep2-dep should remain unaffected.
			f.releaseDep()
			<-f.ctxDepDep.Done()
			synctest.Wait()
			require.NoError(t, f.ctxDep2Dep.Err())

			f.releaseDep2()
			<-f.ctxDep2Dep.Done()

			require.NoError(t, f.terminate())
		})
	})
}

func TestGroupHarness(t *testing.T) {
	t.Run("GoFromReturnedRoutineShouldPanic", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			err := program.RunLocal(t.Context(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				var savedSiblingsGroup program.Group
				var savedDependenciesGroup program.Group
				siblingsGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					savedSiblingsGroup = siblingsGroup
					savedDependenciesGroup = dependenciesGroup
					return nil
				})
				// Let the sibling routine finish.
				synctest.Wait()

				require.PanicsWithValue(t, "Attempted to create a routine in a group provided by a function that has already returned", func() {
					savedSiblingsGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
						require.FailNow(t, "Reusing a saved siblingsGroup is not allowed.")
						return nil
					})
				})
				require.PanicsWithValue(t, "Attempted to create a routine in a group provided by a function that has already returned", func() {
					savedDependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
						require.FailNow(t, "Reusing a saved dependenciesGroup is not allowed.")
						return nil
					})
				})
				return nil
			})
			require.NoError(t, err)
		})
	})
}
