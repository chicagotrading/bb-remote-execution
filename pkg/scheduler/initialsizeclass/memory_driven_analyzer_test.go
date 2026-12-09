package initialsizeclass_test

import (
	"context"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/initialsizeclass"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/proto/iscc"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.uber.org/mock/gomock"
)

const gib = 1 << 30

func TestMemoryDrivenAnalyzer(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	store := mock.NewMockPreviousExecutionStatsStore(ctrl)
	clock := mock.NewMockClock(ctrl)
	analyzer := initialsizeclass.NewMemoryDrivenAnalyzer(
		store,
		clock,
		initialsizeclass.NewActionTimeoutExtractor(30*time.Minute, 60*time.Minute),
		map[uint32]int64{1: 4 * gib, 2: 8 * gib},
		/* residentSetSizeMultiplier = */ 1.25,
		/* historySize = */ 3,
		/* failureCacheDuration = */ 24*time.Hour,
		/* minimumEscalationExitCode = */ 128,
	)

	exampleDigestFunction := digest.MustNewFunction("hello", remoteexecution.DigestFunction_MD5)
	exampleAction := &remoteexecution.Action{
		CommandDigest: &remoteexecution.Digest{
			Hash:      "bf4d2b56ee892c3fc862cdb863a6c2f4",
			SizeBytes: 720,
		},
		InputRootDigest: &remoteexecution.Digest{
			Hash:      "9a0be105e682022830da33578b909521",
			SizeBytes: 951,
		},
	}
	exampleReducedActionDigest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "5057a5db1b97ee73b2466f60e781d607", 39)
	sizeClasses := []uint32{1, 2, 8}

	analyze := func(stats *iscc.PreviousExecutionStats) (*mock.MockPreviousExecutionStatsHandle, initialsizeclass.Selector) {
		handle := mock.NewMockPreviousExecutionStatsHandle(ctrl)
		store.EXPECT().Get(ctx, exampleReducedActionDigest).Return(handle, nil)
		handle.EXPECT().GetMutableProto().Return(stats).AnyTimes()
		selector, err := analyzer.Analyze(ctx, exampleDigestFunction, exampleAction)
		require.NoError(t, err)
		return handle, selector
	}
	succeeded := func(seconds, rss int64) *iscc.PreviousExecution {
		return &iscc.PreviousExecution{
			Outcome:                &iscc.PreviousExecution_Succeeded{Succeeded: &durationpb.Duration{Seconds: seconds}},
			MaximumResidentSetSize: rss,
		}
	}

	t.Run("UnseenRunsOnSmallest", func(t *testing.T) {
		stats := &iscc.PreviousExecutionStats{}
		handle, selector := analyze(stats)

		sizeClassIndex, expectedDuration, timeout, learner := selector.Select(sizeClasses)
		require.Equal(t, 0, sizeClassIndex)
		require.Equal(t, 30*time.Minute, expectedDuration)
		require.Equal(t, 30*time.Minute, timeout)

		handle.EXPECT().Release(true)
		_, _, _, learner2 := learner.Succeeded(10*time.Second, 1*gib, sizeClasses)
		require.Nil(t, learner2)
		testutil.RequireEqualProto(t, &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				1: {PreviousExecutions: []*iscc.PreviousExecution{succeeded(10, 1*gib)}},
			},
		}, stats)
	})

	t.Run("EntryWithoutRSSRunsOnSmallest", func(t *testing.T) {
		// Entries written before RSS was recorded.
		stats := &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				8: {PreviousExecutions: []*iscc.PreviousExecution{succeeded(10, 0)}},
			},
		}
		handle, selector := analyze(stats)

		sizeClassIndex, _, _, learner := selector.Select(sizeClasses)
		require.Equal(t, 0, sizeClassIndex)
		handle.EXPECT().Release(false)
		learner.Abandoned()
	})

	t.Run("MaximumRSSPicksSizeClass", func(t *testing.T) {
		// 4 GiB * 1.25 exceeds the budget of size class 1, but
		// fits in size class 2. The most recent RSS is small,
		// but the maximum over the history is used.
		stats := &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				1: {PreviousExecutions: []*iscc.PreviousExecution{succeeded(10, 4*gib), succeeded(10, 1*gib)}},
			},
		}
		handle, selector := analyze(stats)

		sizeClassIndex, expectedDuration, _, learner := selector.Select(sizeClasses)
		require.Equal(t, 1, sizeClassIndex)
		require.Equal(t, 30*time.Minute, expectedDuration)
		handle.EXPECT().Release(false)
		learner.Abandoned()
	})

	t.Run("TooLargeRunsOnLargest", func(t *testing.T) {
		stats := &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				8: {PreviousExecutions: []*iscc.PreviousExecution{succeeded(120, 7*gib)}},
			},
		}
		handle, selector := analyze(stats)

		sizeClassIndex, expectedDuration, _, learner := selector.Select(sizeClasses)
		require.Equal(t, 2, sizeClassIndex)
		require.Equal(t, 2*time.Minute, expectedDuration)
		handle.EXPECT().Release(true)
		learner.Succeeded(100*time.Second, 7*gib, sizeClasses)
	})

	t.Run("HistoryIsTruncated", func(t *testing.T) {
		stats := &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				2: {PreviousExecutions: []*iscc.PreviousExecution{succeeded(1, 6*gib), succeeded(2, 1*gib), succeeded(3, 1*gib)}},
			},
		}
		handle, selector := analyze(stats)

		sizeClassIndex, _, _, learner := selector.Select(sizeClasses)
		require.Equal(t, 1, sizeClassIndex)
		handle.EXPECT().Release(true)
		learner.Succeeded(4*time.Second, 1*gib, sizeClasses)
		testutil.RequireEqualProto(t, &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				2: {PreviousExecutions: []*iscc.PreviousExecution{succeeded(2, 1*gib), succeeded(3, 1*gib), succeeded(4, 1*gib)}},
			},
		}, stats)
	})

	t.Run("OrdinaryFailureIsNotRetried", func(t *testing.T) {
		stats := &iscc.PreviousExecutionStats{}
		handle, selector := analyze(stats)

		sizeClassIndex, _, _, learner := selector.Select(sizeClasses)
		require.Equal(t, 0, sizeClassIndex)
		handle.EXPECT().Release(false)
		_, _, learner2 := learner.Failed(false, 1)
		require.Nil(t, learner2)
	})

	t.Run("KilledIsRetriedOnLargest", func(t *testing.T) {
		stats := &iscc.PreviousExecutionStats{}
		handle, selector := analyze(stats)

		sizeClassIndex, _, _, learner1 := selector.Select(sizeClasses)
		require.Equal(t, 0, sizeClassIndex)

		clock.EXPECT().Now().Return(time.Unix(1000, 0))
		expectedDuration, timeout, learner2 := learner1.Failed(false, 137)
		require.NotNil(t, learner2)
		require.Equal(t, 30*time.Minute, expectedDuration)
		require.Equal(t, 30*time.Minute, timeout)

		handle.EXPECT().Release(true)
		_, _, _, learner3 := learner2.Succeeded(20*time.Second, 2*gib, sizeClasses)
		require.Nil(t, learner3)
		testutil.RequireEqualProto(t, &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				1: {PreviousExecutions: []*iscc.PreviousExecution{{Outcome: &iscc.PreviousExecution_Failed{Failed: &emptypb.Empty{}}}}},
				8: {PreviousExecutions: []*iscc.PreviousExecution{succeeded(20, 2*gib)}},
			},
			LastSeenFailure: &timestamppb.Timestamp{Seconds: 1000},
		}, stats)

		// While the failure is cached, keep using the largest
		// size class, even though the RSS fits size class 1.
		handle, selector = analyze(stats)
		clock.EXPECT().Now().Return(time.Unix(1000+3600, 0))
		sizeClassIndex, expectedDuration, _, learner4 := selector.Select(sizeClasses)
		require.Equal(t, 2, sizeClassIndex)
		require.Equal(t, 20*time.Second, expectedDuration)
		handle.EXPECT().Release(false)
		learner4.Abandoned()

		// Once it expires, the RSS is used again.
		handle, selector = analyze(stats)
		clock.EXPECT().Now().Return(time.Unix(1000+2*86400, 0))
		sizeClassIndex, _, _, learner5 := selector.Select(sizeClasses)
		require.Equal(t, 0, sizeClassIndex)
		handle.EXPECT().Release(false)
		learner5.Abandoned()
	})

	t.Run("TimeoutIsRetriedOnLargest", func(t *testing.T) {
		stats := &iscc.PreviousExecutionStats{}
		handle, selector := analyze(stats)

		_, _, _, learner1 := selector.Select(sizeClasses)
		clock.EXPECT().Now().Return(time.Unix(1000, 0))
		_, _, learner2 := learner1.Failed(true, 0)
		require.NotNil(t, learner2)

		// Even if the retry is abandoned, the failure is stored.
		handle.EXPECT().Release(true)
		learner2.Abandoned()
		testutil.RequireEqualProto(t, &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				1: {PreviousExecutions: []*iscc.PreviousExecution{{Outcome: &iscc.PreviousExecution_TimedOut{TimedOut: &durationpb.Duration{Seconds: 1800}}}}},
			},
			LastSeenFailure: &timestamppb.Timestamp{Seconds: 1000},
		}, stats)
	})

	t.Run("KilledOnLargestIsFinal", func(t *testing.T) {
		stats := &iscc.PreviousExecutionStats{
			SizeClasses: map[uint32]*iscc.PerSizeClassStats{
				8: {PreviousExecutions: []*iscc.PreviousExecution{succeeded(10, 20*gib)}},
			},
		}
		handle, selector := analyze(stats)

		sizeClassIndex, _, _, learner1 := selector.Select(sizeClasses)
		require.Equal(t, 2, sizeClassIndex)
		clock.EXPECT().Now().Return(time.Unix(1000, 0))
		handle.EXPECT().Release(true)
		_, _, learner2 := learner1.Failed(false, 137)
		require.Nil(t, learner2)
	})
}
