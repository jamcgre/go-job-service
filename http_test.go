package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHTTPFailureIsVisible(t *testing.T) {
	svc := startService(t, ScriptedHandler, 3)
	srv := httptest.NewServer(NewMux(svc))
	t.Cleanup(srv.Close)

	health := getJSON[healthResponse](t, srv.URL+"/health")
	if health.Status != "ok" {
		t.Fatalf("health %+v", health)
	}
	stats := getJSON[statsResponse](t, srv.URL+"/stats")
	if stats.RetriedJobs != 0 {
		t.Fatalf("stats %+v", stats)
	}

	okJob := postJob(t, srv.URL, `{"task":"ping"}`, http.StatusAccepted)
	if okJob.FailForAttempts != 0 || okJob.Status != StatusQueued {
		t.Fatalf("accepted %+v", okJob)
	}
	okJob = waitHTTP(t, srv.URL, okJob.ID)
	if okJob.Status != StatusSucceeded || okJob.Failures != 0 || okJob.LastError != "" {
		t.Fatalf("clean job %+v", okJob)
	}
	stats = getJSON[statsResponse](t, srv.URL+"/stats")
	if stats.RetriedJobs != 0 {
		t.Fatalf("stats after success %+v", stats)
	}

	retried := postJob(t, srv.URL, `{"task":"ping","failForAttempts":1}`, http.StatusAccepted)
	retried = waitHTTP(t, srv.URL, retried.ID)
	if retried.Status != StatusSucceeded || retried.Attempts != 2 || retried.Failures != 1 || retried.Retries != 1 {
		t.Fatalf("retried job %+v", retried)
	}
	if retried.LastError != `task "ping" failed on attempt 1` {
		t.Fatalf("lastError %q", retried.LastError)
	}
	stats = getJSON[statsResponse](t, srv.URL+"/stats")
	if stats.RetriedJobs != 1 {
		t.Fatalf("stats after retry %+v", stats)
	}

	exhausted := postJob(t, srv.URL, `{"task":"ping","failForAttempts":5}`, http.StatusAccepted)
	exhausted = waitHTTP(t, srv.URL, exhausted.ID)
	if exhausted.Status != StatusFailed || exhausted.Attempts != 3 || exhausted.Retries != 2 {
		t.Fatalf("exhausted job %+v", exhausted)
	}
	stats = getJSON[statsResponse](t, srv.URL+"/stats")
	if stats.RetriedJobs != 2 {
		t.Fatalf("stats after two retried jobs %+v", stats)
	}
}

func TestHTTPRejectsBadRequests(t *testing.T) {
	svc := startService(t, ScriptedHandler, 3)
	srv := httptest.NewServer(NewMux(svc))
	t.Cleanup(srv.Close)

	postJob(t, srv.URL, `{}`, http.StatusBadRequest)
	postJob(t, srv.URL, `{"task":" ","failForAttempts":1}`, http.StatusBadRequest)
	postJob(t, srv.URL, `{"task":"ping","failForAttempts":-1}`, http.StatusBadRequest)
	postJob(t, srv.URL, `{"task":"ping","times":1}`, http.StatusBadRequest)
	postJob(t, srv.URL, `not json`, http.StatusBadRequest)

	res, err := http.Get(srv.URL + "/jobs/missing")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("status %d", res.StatusCode)
	}
	if svc.RetriedJobs() != 0 {
		t.Fatalf("retriedJobs %d", svc.RetriedJobs())
	}
}

func TestHealthDownAfterStop(t *testing.T) {
	svc := New(ScriptedHandler, 3)
	srv := httptest.NewServer(NewMux(svc))
	t.Cleanup(srv.Close)
	svc.Stop()

	res, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d", res.StatusCode)
	}
	var body healthResponse
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Status != "down" {
		t.Fatalf("health %+v", body)
	}

	postJob(t, srv.URL, `{"task":"ping"}`, http.StatusServiceUnavailable)
}

func postJob(t *testing.T, base, body string, want int) Job {
	t.Helper()
	res, err := http.Post(base+"/jobs", "application/json", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != want {
		t.Fatalf("status %d body %s", res.StatusCode, raw)
	}
	if want != http.StatusAccepted {
		return Job{}
	}
	var job Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	return job
}

func getJSON[T any](t *testing.T, url string) T {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status %d", url, res.StatusCode)
	}
	var body T
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return body
}

func waitHTTP(t *testing.T, base, id string) Job {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		job := getJSON[Job](t, base+"/jobs/"+id)
		if job.Status == StatusSucceeded || job.Status == StatusFailed {
			return job
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("job %s did not finish", id)
	return Job{}
}
