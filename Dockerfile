# Builds a static binary and runs it as an unprivileged user.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/job-service .

FROM alpine:3.21
RUN adduser -D -H -u 65532 app
COPY --from=build /out/job-service /job-service
USER app
EXPOSE 8080
ENV PORT=8080
ENTRYPOINT ["/job-service"]
