# Job service

A small Go service that accepts a job, puts it on a queue, and retries it when it fails.

The work is a task name. `failForAttempts` tells the worker how many attempts should fail before one succeeds. Each job gets 3 attempts. The handler in `ScriptedHandler` is the place real work would go.

The queue and the retry count live in memory. When the process exits, both are gone. Starting the container again starts an empty service. `--restart unless-stopped` brings the process back.

## Run

```
go run .
```

The process listens on port 8080. Set `PORT` to change it.

```
docker build -t job-service .
docker run --rm -p 8080:8080 job-service
```

To keep it up after a crash:

```
docker run -d --name job-service --restart unless-stopped -p 8080:8080 job-service
```

The image has no host yet. Pick one before creating an account or a bill. Point its health check at `GET /health`.

## API

Submit a job. `202` means it is on the queue.

```
curl.exe -s -X POST http://localhost:8080/jobs -H "Content-Type: application/json" -d "{\"task\":\"ping\",\"failForAttempts\":1}"
```

Read it back:

```
curl.exe -s http://localhost:8080/jobs/1
```

Worker check:

```
curl.exe -s http://localhost:8080/health
```

`{"status":"ok"}` means the worker loop is running. A failing job leaves this as ok.

Retry count:

```
curl.exe -s http://localhost:8080/stats
```

`retriedJobs` is how many jobs failed and were put back on the queue.

## Fields

- `attempts` is how many times the worker has run the job.
- `failures` is how many of those runs returned an error.
- `retries` is how many times that job went back on the queue.
- `lastError` is the latest failure message. A later success leaves the message in place.
- `retriedJobs` counts jobs, not attempts. The first retry of a job adds one. A second retry of the same job does not. A job that fails on its only attempt is not in the count.

## How the pieces fit

`Submit` stores the job and appends its id to a list. One worker takes the next id, runs it, and on failure appends it again when attempts remain. The HTTP handlers read the same records under one lock. The worker starts before the process accepts connections. `Stop` cancels the attempt in progress and marks anything still queued as failed.
