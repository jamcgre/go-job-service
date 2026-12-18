package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
)

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"

	maxTaskLength = 200
)

var (
	ErrEmptyTask   = errors.New("task is required")
	ErrTaskTooLong = errors.New("task must be 200 characters or fewer")
	ErrBadFailFor  = errors.New("failForAttempts must be zero or greater")
	ErrNotFound    = errors.New("job not found")
	ErrStopped     = errors.New("service is stopped")
)

// Handler runs one attempt. attempt starts at 1.
type Handler func(ctx context.Context, task string, attempt, failForAttempts int) error

// ScriptedHandler fails the first failForAttempts tries, then succeeds.
// That is the whole task in this version: a name, plus a way to see a retry.
func ScriptedHandler(ctx context.Context, task string, attempt, failForAttempts int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if attempt <= failForAttempts {
		return fmt.Errorf("task %q failed on attempt %d", task, attempt)
	}
	return nil
}

// Job is the record a caller can read back.
// LastError is the latest failure message. A later success leaves it in place.
type Job struct {
	ID              string `json:"id"`
	Task            string `json:"task"`
	Status          string `json:"status"`
	Attempts        int    `json:"attempts"`
	Failures        int    `json:"failures"`
	Retries         int    `json:"retries"`
	LastError       string `json:"lastError"`
	MaxAttempts     int    `json:"maxAttempts"`
	FailForAttempts int    `json:"failForAttempts"`

	// Closed once, when status becomes succeeded or failed.
	done chan struct{}
}

// Service is an in-memory queue and the worker that pulls it.
// Jobs and retriedJobs live in this process. A restart starts empty.
type Service struct {
	mu          sync.Mutex
	cond        *sync.Cond
	jobs        map[string]*Job
	queue       []string
	nextID      int
	retriedJobs int
	maxAttempts int
	handler     Handler
	workerUp    bool
	stopped     bool
	ctx         context.Context
	cancel      context.CancelFunc
	workerDone  chan struct{}
}

func New(handler Handler, maxAttempts int) *Service {
	if handler == nil {
		panic("job service: nil handler")
	}
	if maxAttempts < 1 {
		panic("job service: maxAttempts must be at least 1")
	}
	ctx, cancel := context.WithCancel(context.Background())
	svc := &Service{
		jobs:        make(map[string]*Job),
		handler:     handler,
		maxAttempts: maxAttempts,
		ctx:         ctx,
		cancel:      cancel,
		workerDone:  make(chan struct{}),
	}
	svc.cond = sync.NewCond(&svc.mu)
	started := make(chan struct{})
	go svc.run(started)
	<-started
	return svc
}

func (s *Service) run(started chan struct{}) {
	s.mu.Lock()
	s.workerUp = true
	s.mu.Unlock()
	close(started)

	for {
		id, ok := s.pop()
		if !ok {
			break
		}
		s.execute(id)
	}

	s.dropQueued()
	s.mu.Lock()
	s.workerUp = false
	s.mu.Unlock()
	close(s.workerDone)
}

func (s *Service) pop() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.queue) == 0 && !s.stopped {
		s.cond.Wait()
	}
	if s.stopped {
		return "", false
	}
	id := s.queue[0]
	s.queue = s.queue[1:]
	return id, true
}

// Stop cancels the current attempt and leaves any job still queued as failed.
// Those jobs were not retried by the shutdown, so they do not change retriedJobs.
func (s *Service) Stop() {
	s.mu.Lock()
	if !s.stopped {
		s.stopped = true
		s.cancel()
		s.cond.Broadcast()
	}
	s.mu.Unlock()
	<-s.workerDone
}

func (s *Service) Submit(task string, failForAttempts int) (Job, error) {
	task = strings.TrimSpace(task)
	if task == "" {
		return Job{}, ErrEmptyTask
	}
	if len(task) > maxTaskLength {
		return Job{}, ErrTaskTooLong
	}
	if failForAttempts < 0 {
		return Job{}, ErrBadFailFor
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return Job{}, ErrStopped
	}
	s.nextID++
	job := &Job{
		ID:              strconv.Itoa(s.nextID),
		Task:            task,
		Status:          StatusQueued,
		MaxAttempts:     s.maxAttempts,
		FailForAttempts: failForAttempts,
		done:            make(chan struct{}),
	}
	s.jobs[job.ID] = job
	s.queue = append(s.queue, job.ID)
	s.cond.Broadcast()
	return *job, nil
}

func (s *Service) Get(id string) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return *job, nil
}

// RetriedJobs is the number of jobs that failed and were queued again.
// Each job counts once. A failure that is not followed by a retry does not count.
func (s *Service) RetriedJobs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retriedJobs
}

// Healthy reports whether the worker loop is running.
func (s *Service) Healthy() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.workerUp && !s.stopped
}

// Wait blocks until the job succeeds or fails.
func (s *Service) Wait(ctx context.Context, id string) (Job, error) {
	s.mu.Lock()
	job, ok := s.jobs[id]
	if !ok {
		s.mu.Unlock()
		return Job{}, ErrNotFound
	}
	if job.Status == StatusSucceeded || job.Status == StatusFailed {
		copy := *job
		s.mu.Unlock()
		return copy, nil
	}
	done := job.done
	s.mu.Unlock()

	select {
	case <-ctx.Done():
		got, err := s.Get(id)
		if err == nil && (got.Status == StatusSucceeded || got.Status == StatusFailed) {
			return got, nil
		}
		return Job{}, ctx.Err()
	case <-done:
		return s.Get(id)
	}
}

func (s *Service) execute(id string) {
	task, attempt, failFor, ok := s.begin(id)
	if !ok {
		return
	}
	err := s.runHandler(s.ctx, task, attempt, failFor)
	s.finish(id, err)
}

func (s *Service) begin(id string) (task string, attempt int, failFor int, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, exists := s.jobs[id]
	if !exists || job.Status == StatusSucceeded || job.Status == StatusFailed {
		return "", 0, 0, false
	}
	job.Status = StatusRunning
	job.Attempts++
	return job.Task, job.Attempts, job.FailForAttempts, true
}

func (s *Service) runHandler(ctx context.Context, task string, attempt, failFor int) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("panic: %v", rec)
		}
	}()
	err = s.handler(ctx, task, attempt, failFor)
	return err
}

func (s *Service) finish(id string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return
	}
	if err != nil {
		job.Failures++
		job.LastError = err.Error()
		log.Printf("job %s attempt %d failed: %s", job.ID, job.Attempts, err)
		if !s.stopped && job.Attempts < job.MaxAttempts {
			job.Retries++
			job.Status = StatusQueued
			// Count the job once, the first time a failure puts it back on the queue.
			if job.Retries == 1 {
				s.retriedJobs++
			}
			s.queue = append(s.queue, job.ID)
			log.Printf("job %s queued for retry %d", job.ID, job.Retries)
		} else {
			job.Status = StatusFailed
			markDone(job)
			log.Printf("job %s failed", job.ID)
		}
		return
	}
	job.Status = StatusSucceeded
	markDone(job)
	log.Printf("job %s succeeded on attempt %d", job.ID, job.Attempts)
}

func markDone(job *Job) {
	select {
	case <-job.done:
	default:
		close(job.done)
	}
}

func (s *Service) dropQueued() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.queue {
		job := s.jobs[id]
		if job == nil || job.Status != StatusQueued {
			continue
		}
		job.Status = StatusFailed
		if job.LastError == "" {
			job.LastError = ErrStopped.Error()
		}
		markDone(job)
		log.Printf("job %s failed: %s", job.ID, ErrStopped)
	}
	s.queue = nil
}
