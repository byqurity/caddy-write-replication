# caddy-write-replication

Caddy handler that mirrors write requests to multiple backends and retries failed targets later.

## Installation

If the repository is located at `github.com/byqurity/caddy-write-replication`:

```sh
xcaddy build --with github.com/byqurity/caddy-write-replication
```

If you publish it under a different GitHub repository, the module path in [go.mod](/Users/kb/Development/caddy-write-replication/go.mod:1) must match that repository.

## Caddyfile

```caddyfile
write_replication http://upstream-a:9001 http://upstream-b:9002 {
    admin_path /.status
    queue /var/lib/caddy/write-replication
    retry_interval 10s
    timeout 60s
}
```

The status endpoint is available at `/.status` by default.

* `Accept: text/html` returns a clear status page showing the queue, pending jobs, upstream count and target status.
* `Accept: application/json` returns the same data as JSON for automation.
* File sizes and queue file details in the HTML view are loaded only when clicking `Load details`.

## Local Tests

The end-to-end tests are located under `tests/*` and run directly as real Go tests without Docker or a shell harness.

```sh
go test ./...
```

If your Go cache outside the project is not writable, you can also use:

```sh
mkdir -p /private/tmp/go-build-cache /private/tmp/go-tmp
env GOCACHE=/private/tmp/go-build-cache GOTMPDIR=/private/tmp/go-tmp go test ./...
```

## Local Demo

For local testing in the browser, there is a small starter under `tests/local`.

```sh
go run ./tests/local
```

It starts:

* two small local test upstreams
* Caddy with a default Caddyfile
* the status page at `http://127.0.0.1:8080/.status`