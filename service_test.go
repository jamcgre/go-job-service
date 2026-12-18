package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func startService(t *testing.T, handler Handler, maxAttempts int) *Service {
	t.Helper()
	svc := New(handler, maxAttempts)
	t.Cleanup(svc.Stop)
	return svc
}

func mustSubmit(t *testing.T, svc *Service, task string, failForAttempts int) Job {
	t.Helper()
	job, err := svc.Submit(task, failForAttempts)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("submit status %s", job.Status)
	}
	if job.Attempts != 0 || job.Failures != 0 || job.Retries != 0 {
		t.Fatalf("submit record %+v", job)
	}
	return job
}

func mustWait(t *testing.T, svc *Service, id string) Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	job, err := svc.Wait(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func TestFailureCases(t *testing.T) {
	tests := []struct {
		name         string
		maxAttempts  int
		failFor      int
		wantStatus   string
		wantAttempts int
		wantFailures int
		wantRetries  int
		wantRetried  int
		wantError    string
	}{
		{
			name:         "first attempt succeeds",
			maxAttempts:  3,
			failFor:      0,
			wantStatus:   StatusSucceeded,
			wantAttempts: 1,
			wantRetried:  0,
		},
		{
			name:         "one failure is retried and then succeeds",
			maxAttempts:  3,
			failFor:      1,
			wantStatus:   StatusSucceeded,
			wantAttempts: 2,
			wantFailures: 1,
			wantRetries:  1,
			wantRetried:  1,
			wantError:    `task "ping" failed on attempt 1`,
		},
		{
			name:         "two failures count as one retried job",
			maxAttempts:  3,
			failFor:      2,
			wantStatus:   StatusSucceeded,
			wantAttempts: 3,
			wantFailures: 2,
			wantRetries:  2,
			wantRetried:  1,
			wantError:    `task "ping" failed on attempt 2`,
		},
		{
			name:         "exhausted attempts stay failed",
			maxAttempts:  3,
			failFor:      5,
			wantStatus:   StatusFailed,
			wantAttempts: 3,
			wantFailures: 3,
			wantRetries:  2,
			wantRetried:  1,
			wantError:    `task "ping" failed on attempt 3`,
		},
		{
			name:         "a single failed attempt is not a retry",
			maxAttempts:  1,
			failFor:      1,
			wantStatus:   StatusFailed,
			wantAttempts: 1,
			wantFailures: 1,
			wantRetries:  0,
			wantRetried:  0,
			wantError:    `task "ping" failed on attempt 1`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := startService(t, ScriptedHandler, tt.maxAttempts)
			submitted := mustSubmit(t, svc, "ping", tt.failFor)
			got := mustWait(t, svc, submitted.ID)

			if got.Status != tt.wantStatus {
				t.Fatalf("status %s", got.Status)
			}
			if got.Attempts != tt.wantAttempts || got.Failures != tt.wantFailures || got.Retries != tt.wantRetries {
				t.Fatalf("attempts %d failures %d retries %d", got.Attempts, got.Failures, got.Retries)
			}
			if got.LastError != tt.wantError {
				t.Fatalf("lastError %q", got.LastError)
			}
			if svc.RetriedJobs() != tt.wantRetried {
				t.Fatalf("retriedJobs %d", svc.RetriedJobs())
			}
			if !svc.Healthy() {
				t.Fatal("worker stopped")
			}
		})
	}
}

func TestRetriedJobsCountsEachJobOnce(t *testing.T) {
	svc := startService(t, ScriptedHandler, 3)
	var ids []string
	for i := 0; i < 2; i++ {
		job := mustSubmit(t, svc, "ping", 5)
		ids = append(ids, job.ID)
	}
	clean := mustSubmit(t, svc, "ping", 0)
	for _, id := range ids {
		got := mustWait(t, svc, id)
		if got.Status != StatusFailed || got.Retries != 2 {
			t.Fatalf("job %s status %s retries %d", id, got.Status, got.Retries)
		}
	}
	if got := mustWait(t, svc, clean.ID); got.Status != StatusSucceeded || got.Failures != 0 {
		t.Fatalf("clean job %+v", got)
	}
	if svc.RetriedJobs() != 2 {
		t.Fatalf("retriedJobs %d", svc.RetriedJobs())
	}
}

func TestPanicIsAFailedAttemptAndTheWorkerContinues(t *testing.T) {
	svc := startService(t, func(ctx context.Context, task string, attempt, failFor int) error {
		if task == "bad" {
			panic("handler blew up")
		}
		return nil
	}, 2)

	bad := mustSubmit(t, svc, "bad", 0)
	got := mustWait(t, svc, bad.ID)
	if got.Status != StatusFailed {
		t.Fatalf("status %s", got.Status)
	}
	if got.Attempts != 2 || got.Failures != 2 || got.Retries != 1 {
		t.Fatalf("attempts %d failures %d retries %d", got.Attempts, got.Failures, got.Retries)
	}
	if !strings.Contains(got.LastError, "panic: handler blew up") {
		t.Fatalf("lastError %q", got.LastError)
	}
	if svc.RetriedJobs() != 1 {
		t.Fatalf("retriedJobs %d", svc.RetriedJobs())
	}

	next := mustSubmit(t, svc, "good", 0)
	if got := mustWait(t, svc, next.ID); got.Status != StatusSucceeded {
		t.Fatalf("next status %s", got.Status)
	}
	if svc.RetriedJobs() != 1 {
		t.Fatalf("retriedJobs after next %d", svc.RetriedJobs())
	}
}

func TestSubmitRejectsBadWork(t *testing.T) {
	svc := startService(t, ScriptedHandler, 3)
	if _, err := svc.Submit("   ", 0); !errors.Is(err, ErrEmptyTask) {
		t.Fatalf("blank task %v", err)
	}
	if _, err := svc.Submit(strings.Repeat("a", 201), 0); !errors.Is(err, ErrTaskTooLong) {
		t.Fatalf("long task %v", err)
	}
	if _, err := svc.Submit("ping", -1); !errors.Is(err, ErrBadFailFor) {
		t.Fatalf("failFor %v", err)
	}
	if _, err := svc.Get("missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get %v", err)
	}
	if svc.RetriedJobs() != 0 {
		t.Fatalf("retriedJobs %d", svc.RetriedJobs())
	}
}

func TestWorkerRunsTheJobOffTheRequest(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }

	svc := startService(t, func(ctx context.Context, task string, attempt, failFor int) error {
		close(entered)
		<-release
		return nil
	}, 3)
	t.Cleanup(unblock)

	job := mustSubmit(t, svc, " ping ", 0)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not take the job")
	}
	got, err := svc.Get(job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Task != "ping" {
		t.Fatalf("task %q", got.Task)
	}
	if got.Status != StatusRunning || got.Attempts != 1 {
		t.Fatalf("status %s attempts %d", got.Status, got.Attempts)
	}
	unblock()
	if done := mustWait(t, svc, job.ID); done.Status != StatusSucceeded {
		t.Fatalf("status %s", done.Status)
	}
}

func TestStopRecordsQueuedWorkAsFailed(t *testing.T) {
	entered := make(chan struct{})
	svc := New(func(ctx context.Context, task string, attempt, failFor int) error {
		if task == "block" {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}, 3)
	t.Cleanup(svc.Stop)

	running := mustSubmit(t, svc, "block", 0)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not take the job")
	}
	queued := mustSubmit(t, svc, "waiting", 0)
	svc.Stop()

	gotRunning, err := svc.Get(running.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotRunning.Status != StatusFailed || gotRunning.Retries != 0 {
		t.Fatalf("running job %+v", gotRunning)
	}
	gotQueued, err := svc.Get(queued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotQueued.Status != StatusFailed || gotQueued.LastError != ErrStopped.Error() || gotQueued.Retries != 0 {
		t.Fatalf("queued job %+v", gotQueued)
	}
	if svc.RetriedJobs() != 0 {
		t.Fatalf("retriedJobs %d", svc.RetriedJobs())
	}
	if svc.Healthy() {
		t.Fatal("health stayed up")
	}
	if _, err := svc.Submit("late", 0); !errors.Is(err, ErrStopped) {
		t.Fatalf("submit after stop %v", err)
	}
}

func TestConcurrentSubmits(t *testing.T) {
	svc := startService(t, ScriptedHandler, 3)
	const n = 20
	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			failFor := 0
			if i%2 == 0 {
				failFor = 1
			}
			job, err := svc.Submit("ping", failFor)
			if err != nil {
				t.Errorf("submit: %v", err)
				return
			}
			ids[i] = job.ID
		}(i)
	}
	wg.Wait()

	for i, id := range ids {
		if id == "" {
			t.Fatalf("missing id %d", i)
		}
		got := mustWait(t, svc, id)
		if i%2 == 0 {
			if got.Status != StatusSucceeded || got.Retries != 1 {
				t.Fatalf("job %d %+v", i, got)
			}
			continue
		}
		if got.Status != StatusSucceeded || got.Retries != 0 {
			t.Fatalf("job %d %+v", i, got)
		}
	}
	if svc.RetriedJobs() != n/2 {
		t.Fatalf("retriedJobs %d", svc.RetriedJobs())
	}
}
