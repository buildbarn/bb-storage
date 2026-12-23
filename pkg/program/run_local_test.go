package program_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/stretchr/testify/require"
)

func TestRunLocalErrorPropagation(t *testing.T) {
	t.Run("ReturnsSingleError", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			err := program.RunLocal(t.Context(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				return errors.New("single")
			})
			require.ErrorContains(t, err, "single")
		})
	})

	t.Run("ReturnsFirstSiblingError", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			err := program.RunLocal(t.Context(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				siblingsGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					return errors.New("first-sib")
				})
				<-ctx.Done()
				return errors.New("second-sib")
			})
			require.ErrorContains(t, err, "first-sib")
		})
	})

	t.Run("ReturnsErrorWithFollowUpSuccess", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			err := program.RunLocal(t.Context(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				siblingsGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					return errors.New("the-error")
				})
				<-ctx.Done()
				// Return success.
				return nil
			})
			require.ErrorContains(t, err, "the-error")
		})
	})

	t.Run("ReturnsFirstDependencyError", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			err := program.RunLocal(t.Context(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					<-ctx.Done()
					return errors.New("second-dep")
				})
				dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					return errors.New("first-dep")
				})
				return nil
			})
			require.ErrorContains(t, err, "first-dep")
		})
	})

	t.Run("ReturnsFirstErrorAmongSiblingAndDependency", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			err := program.RunLocal(t.Context(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				siblingsGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					<-ctx.Done()
					return errors.New("sib")
				})
				dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					return errors.New("first-dep")
				})
				<-ctx.Done()
				return errors.New("root")
			})
			require.ErrorContains(t, err, "first-dep")
		})
	})
}

func TestRunLocalCancellation(t *testing.T) {
	t.Run("Success", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			go func() {
				err := program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					<-ctx.Done()
					return nil
				})
				require.NoError(t, err)
			}()
			cancel()
			synctest.Wait()
		})
	})

	t.Run("ErrorAfterCancel", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			go func() {
				err := program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					<-ctx.Done()
					return errors.New("error-after-cancel")
				})
				require.ErrorContains(t, err, "error-after-cancel")
			}()
			cancel()
			synctest.Wait()
		})
	})
}
