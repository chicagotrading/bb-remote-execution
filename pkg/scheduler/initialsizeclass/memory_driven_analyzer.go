package initialsizeclass

import (
	"context"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/proto/iscc"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type memoryDrivenAnalyzer struct {
	store                     PreviousExecutionStatsStore
	clock                     clock.Clock
	actionTimeoutExtractor    *ActionTimeoutExtractor
	sizeClassMemoryBudgets    map[uint32]int64
	residentSetSizeMultiplier float64
	historySize               int
	failureCacheDuration      time.Duration
	minimumEscalationExitCode int32
}

// NewMemoryDrivenAnalyzer creates an Analyzer that selects the size
// class on which actions are run based on the peak resident set size
// (RSS) of previous executions, stored in the Initial Size Class Cache
// (ISCC).
//
// Actions without a recorded RSS run on the smallest size class that
// has a memory budget. Other actions run on the smallest size class
// whose budget is at least the largest RSS in the history, multiplied
// by residentSetSizeMultiplier. Failures that are likely caused by a
// lack of resources are retried on the largest size class, and cause
// future invocations to run on the largest size class for
// failureCacheDuration. Other failures are not retried.
func NewMemoryDrivenAnalyzer(store PreviousExecutionStatsStore, clock clock.Clock, actionTimeoutExtractor *ActionTimeoutExtractor, sizeClassMemoryBudgets map[uint32]int64, residentSetSizeMultiplier float64, historySize int, failureCacheDuration time.Duration, minimumEscalationExitCode int32) Analyzer {
	return &memoryDrivenAnalyzer{
		store:                     store,
		clock:                     clock,
		actionTimeoutExtractor:    actionTimeoutExtractor,
		sizeClassMemoryBudgets:    sizeClassMemoryBudgets,
		residentSetSizeMultiplier: residentSetSizeMultiplier,
		historySize:               historySize,
		failureCacheDuration:      failureCacheDuration,
		minimumEscalationExitCode: minimumEscalationExitCode,
	}
}

func (a *memoryDrivenAnalyzer) Analyze(ctx context.Context, digestFunction digest.Function, action *remoteexecution.Action) (Selector, error) {
	timeout, err := a.actionTimeoutExtractor.ExtractTimeout(action)
	if err != nil {
		return nil, err
	}
	reducedActionDigest, err := blobstore.GetReducedActionDigest(digestFunction, action)
	if err != nil {
		return nil, util.StatusWrapWithCode(err, codes.InvalidArgument, "Failed to obtain reduced action digest")
	}
	handle, err := a.store.Get(ctx, reducedActionDigest)
	if err != nil {
		return nil, util.StatusWrapf(err, "Failed to read previous execution stats for reduced action digest %#v", reducedActionDigest.String())
	}
	return &memoryDrivenSelector{
		analyzer: a,
		handle:   handle,
		timeout:  timeout,
	}, nil
}

// getMaximumResidentSetSize returns the largest RSS recorded in the
// history of any size class, or zero if none is recorded.
func getMaximumResidentSetSize(stats *iscc.PreviousExecutionStats) int64 {
	var maximum int64
	for _, perSizeClassStats := range stats.SizeClasses {
		for _, previousExecution := range perSizeClassStats.PreviousExecutions {
			if rss := previousExecution.GetMaximumResidentSetSize(); rss > maximum {
				maximum = rss
			}
		}
	}
	return maximum
}

type memoryDrivenSelector struct {
	analyzer *memoryDrivenAnalyzer
	handle   PreviousExecutionStatsHandle
	timeout  time.Duration
}

func (s *memoryDrivenSelector) Select(sizeClasses []uint32) (int, time.Duration, time.Duration, Learner) {
	a := s.analyzer
	stats := s.handle.GetMutableProto()
	if stats.SizeClasses == nil {
		stats.SizeClasses = map[uint32]*iscc.PerSizeClassStats{}
	}

	largestIndex := len(sizeClasses) - 1
	sizeClassIndex := largestIndex
	if lastSeenFailure := stats.LastSeenFailure; lastSeenFailure.CheckValid() != nil || lastSeenFailure.AsTime().Before(a.clock.Now().Add(-a.failureCacheDuration)) {
		requiredMemory := float64(getMaximumResidentSetSize(stats)) * a.residentSetSizeMultiplier
		for i, sizeClass := range sizeClasses[:largestIndex] {
			if budget, ok := a.sizeClassMemoryBudgets[sizeClass]; ok && float64(budget) >= requiredMemory {
				sizeClassIndex = i
				break
			}
		}
	}

	sizeClass := sizeClasses[sizeClassIndex]
	return sizeClassIndex,
		getExpectedExecutionDuration(stats.SizeClasses, sizeClass, s.timeout),
		s.timeout,
		&memoryDrivenLearner{
			analyzer:         a,
			handle:           s.handle,
			timeout:          s.timeout,
			sizeClass:        sizeClass,
			largestSizeClass: sizeClasses[largestIndex],
		}
}

func (s *memoryDrivenSelector) Abandoned() {
	s.handle.Release(false)
	s.handle = nil
}

type memoryDrivenLearner struct {
	analyzer         *memoryDrivenAnalyzer
	handle           PreviousExecutionStatsHandle
	timeout          time.Duration
	sizeClass        uint32
	largestSizeClass uint32
	dirty            bool
}

func (l *memoryDrivenLearner) addPreviousExecution(previousExecution *iscc.PreviousExecution) {
	perSizeClassStatsMap := l.handle.GetMutableProto().SizeClasses
	perSizeClassStats, ok := perSizeClassStatsMap[l.sizeClass]
	if !ok {
		perSizeClassStats = &iscc.PerSizeClassStats{}
		perSizeClassStatsMap[l.sizeClass] = perSizeClassStats
	}
	perSizeClassStats.PreviousExecutions = append(perSizeClassStats.PreviousExecutions, previousExecution)
	if n, historySize := len(perSizeClassStats.PreviousExecutions), l.analyzer.historySize; n > historySize {
		perSizeClassStats.PreviousExecutions = perSizeClassStats.PreviousExecutions[n-historySize:]
	}
	l.dirty = true
}

func (l *memoryDrivenLearner) release() {
	l.handle.Release(l.dirty)
	l.handle = nil
}

func (l *memoryDrivenLearner) Succeeded(duration time.Duration, maximumResidentSetSize int64, sizeClasses []uint32) (int, time.Duration, time.Duration, Learner) {
	l.addPreviousExecution(&iscc.PreviousExecution{
		Outcome: &iscc.PreviousExecution_Succeeded{
			Succeeded: durationpb.New(duration),
		},
		MaximumResidentSetSize: maximumResidentSetSize,
	})
	l.release()
	return 0, 0, 0, nil
}

func (l *memoryDrivenLearner) Failed(timedOut bool, exitCode int32) (time.Duration, time.Duration, Learner) {
	a := l.analyzer
	if !timedOut && exitCode != 0 && exitCode < a.minimumEscalationExitCode {
		// Ordinary failure, such as a compilation error. Running
		// it on a larger size class won't change the outcome.
		l.release()
		return 0, 0, nil
	}

	if timedOut {
		l.addPreviousExecution(&iscc.PreviousExecution{
			Outcome: &iscc.PreviousExecution_TimedOut{
				TimedOut: durationpb.New(l.timeout),
			},
		})
	} else {
		l.addPreviousExecution(&iscc.PreviousExecution{
			Outcome: &iscc.PreviousExecution_Failed{
				Failed: &emptypb.Empty{},
			},
		})
	}
	stats := l.handle.GetMutableProto()
	stats.LastSeenFailure = timestamppb.New(a.clock.Now())

	if l.sizeClass == l.largestSizeClass {
		l.release()
		return 0, 0, nil
	}
	l.sizeClass = l.largestSizeClass
	return getExpectedExecutionDuration(stats.SizeClasses, l.largestSizeClass, l.timeout), l.timeout, l
}

func (l *memoryDrivenLearner) Abandoned() {
	l.release()
}
