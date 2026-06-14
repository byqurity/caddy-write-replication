package tests

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	wr "github.com/byqurity/caddy-write-replication"
	"github.com/caddyserver/caddy/v2"
)

func TestWriteReplicationFlow(t *testing.T) {
	t.Logf("starting write_replication flow test")

	upstreamA := newTestBackend(t, "upstream-a.invalid")
	upstreamB := newTestBackend(t, "upstream-b.invalid")

	queueDir := newEnvTempDir(t, "WRITE_REPLICATION_TEST_TMPDIR", "queue-")
	repl := &wr.WriteReplication{
		Upstreams:     []string{upstreamA.URL(), upstreamB.URL()},
		AdminPath:     "/.status",
		QueueDir:      queueDir,
		RetryInterval: caddy.Duration(20 * time.Millisecond),
		Timeout:       caddy.Duration(time.Second),
	}
	repl.SetHTTPClient(&http.Client{
		Timeout: time.Second,
		Transport: testTransport{
			backends: map[string]*testBackend{
				upstreamA.Host(): upstreamA,
				upstreamB.Host(): upstreamB,
			},
		},
	})

	next := testNextHandler{backend: upstreamA}

	t.Run("admin empty", func(t *testing.T) {
		t.Log("checking empty admin JSON and HTML views")
		res := executeRequest(t, repl, next, http.MethodGet, repl.AdminPath, "", map[string]string{
			"Accept": "application/json",
		})
		assertStatus(t, res.Code, http.StatusOK)
		assertContains(t, res.Body.String(), `"total_jobs": 0`)
		assertContains(t, res.Body.String(), `"upstream_count": 2`)
		assertContains(t, res.Body.String(), `"healthy": true`)

		res = executeRequest(t, repl, next, http.MethodGet, repl.AdminPath, "", map[string]string{
			"Accept": "text/html",
		})
		assertStatus(t, res.Code, http.StatusOK)
		assertContains(t, res.Body.String(), "Keine offenen Jobs")
		assertContains(t, res.Body.String(), "2 aktiv konfiguriert")
		assertContains(t, res.Body.String(), "up")
	})

	t.Run("propfind passthrough", func(t *testing.T) {
		t.Log("checking PROPFIND passthrough")
		res := executeRequest(t, repl, next, "PROPFIND", "/", "", map[string]string{
			"Depth": "0",
		})
		assertStatus(t, res.Code, http.StatusMultiStatus)
	})

	t.Run("all backends up", func(t *testing.T) {
		t.Log("checking PUT + GET with both upstreams healthy")
		file := "all-up.txt"
		body := "all-up-body"

		res := executeRequest(t, repl, next, http.MethodPut, "/"+file, body, map[string]string{
			"Content-Type": "text/plain",
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)
		upstreamA.assertContent(t, file, body)
		upstreamB.assertContent(t, file, body)

		res = executeRequest(t, repl, next, http.MethodGet, "/"+file, "", nil)
		assertStatus(t, res.Code, http.StatusOK)
		if got := res.Body.String(); got != body {
			t.Fatalf("GET body = %q, want %q", got, body)
		}

		assertAdminJobCount(t, repl, 0)
	})

	t.Run("copy up", func(t *testing.T) {
		t.Log("checking COPY with both upstreams healthy")
		src := "copy-src-up.txt"
		dst := "copy-dst-up.txt"
		body := "copy-up-body"

		res := executeRequest(t, repl, next, http.MethodPut, "/"+src, body, map[string]string{
			"Content-Type": "text/plain",
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)

		res = executeRequest(t, repl, next, "COPY", "/"+src, "", map[string]string{
			"Destination": "http://example.test/" + dst,
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)
		upstreamA.assertContent(t, src, body)
		upstreamB.assertContent(t, src, body)
		upstreamA.assertContent(t, dst, body)
		upstreamB.assertContent(t, dst, body)
		assertAdminJobCount(t, repl, 0)
	})

	t.Run("move up", func(t *testing.T) {
		t.Log("checking MOVE with both upstreams healthy")
		src := "move-src-up.txt"
		dst := "move-dst-up.txt"
		body := "move-up-body"

		res := executeRequest(t, repl, next, http.MethodPut, "/"+src, body, map[string]string{
			"Content-Type": "text/plain",
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)

		res = executeRequest(t, repl, next, "MOVE", "/"+src, "", map[string]string{
			"Destination": "http://example.test/" + dst,
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)
		upstreamA.assertMissing(t, src)
		upstreamB.assertMissing(t, src)
		upstreamA.assertContent(t, dst, body)
		upstreamB.assertContent(t, dst, body)
		assertAdminJobCount(t, repl, 0)
	})

	t.Run("upstream a down and retry", func(t *testing.T) {
		t.Log("checking retry flow when upstream A is down")
		upstreamA.SetHealthy(false)
		defer upstreamA.SetHealthy(true)

		file := "a-down.txt"
		body := "a-down-body"
		res := executeRequest(t, repl, next, http.MethodPut, "/"+file, body, map[string]string{
			"Content-Type": "text/plain",
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)
		upstreamA.assertMissing(t, file)
		upstreamB.assertContent(t, file, body)

		assertAdminPending(t, repl, file, int64(len(body)))

		upstreamA.SetHealthy(true)
		flushNow(t, repl)
		upstreamA.assertContent(t, file, body)
		assertAdminJobCount(t, repl, 0)
	})

	t.Run("copy with upstream a down", func(t *testing.T) {
		t.Log("checking COPY retry flow when upstream A is down")
		upstreamA.SetHealthy(false)
		defer upstreamA.SetHealthy(true)

		src := "copy-src-a-down.txt"
		dst := "copy-dst-a-down.txt"
		body := "copy-a-down-body"

		res := executeRequest(t, repl, next, http.MethodPut, "/"+src, body, map[string]string{
			"Content-Type": "text/plain",
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)

		res = executeRequest(t, repl, next, "COPY", "/"+src, "", map[string]string{
			"Destination": "http://example.test/" + dst,
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)

		upstreamA.assertMissing(t, dst)
		upstreamB.assertContent(t, src, body)
		upstreamB.assertContent(t, dst, body)

		upstreamA.SetHealthy(true)
		flushNow(t, repl)
		upstreamA.assertContent(t, src, body)
		upstreamA.assertContent(t, dst, body)
		assertAdminJobCount(t, repl, 0)
	})

	t.Run("upstream b down and retry", func(t *testing.T) {
		t.Log("checking retry flow when upstream B is down")
		upstreamB.SetHealthy(false)
		defer upstreamB.SetHealthy(true)

		file := "b-down.txt"
		body := "b-down-body"
		res := executeRequest(t, repl, next, http.MethodPut, "/"+file, body, map[string]string{
			"Content-Type": "text/plain",
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)
		upstreamA.assertContent(t, file, body)
		upstreamB.assertMissing(t, file)

		upstreamB.SetHealthy(true)
		flushNow(t, repl)
		upstreamB.assertContent(t, file, body)
		assertAdminJobCount(t, repl, 0)
	})

	t.Run("move with upstream b down", func(t *testing.T) {
		t.Log("checking MOVE retry flow when upstream B is down")
		src := "move-src-b-down.txt"
		dst := "move-dst-b-down.txt"
		body := "move-b-down-body"

		res := executeRequest(t, repl, next, http.MethodPut, "/"+src, body, map[string]string{
			"Content-Type": "text/plain",
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)
		upstreamA.assertContent(t, src, body)
		upstreamB.assertContent(t, src, body)

		upstreamB.SetHealthy(false)
		defer upstreamB.SetHealthy(true)

		res = executeRequest(t, repl, next, "MOVE", "/"+src, "", map[string]string{
			"Destination": "http://example.test/" + dst,
		})
		assertAnyStatus(t, res.Code, http.StatusCreated, http.StatusOK, http.StatusNoContent)
		upstreamA.assertMissing(t, src)
		upstreamA.assertContent(t, dst, body)
		upstreamB.assertContent(t, src, body)
		upstreamB.assertMissing(t, dst)

		upstreamB.SetHealthy(true)
		flushNow(t, repl)
		upstreamB.assertMissing(t, src)
		upstreamB.assertContent(t, dst, body)
		assertAdminJobCount(t, repl, 0)
	})

	t.Run("both backends down", func(t *testing.T) {
		t.Log("checking total failure path when both upstreams are down")
		upstreamA.SetHealthy(false)
		upstreamB.SetHealthy(false)
		defer upstreamA.SetHealthy(true)
		defer upstreamB.SetHealthy(true)

		file := "both-down.txt"
		body := "both-down-body"
		res := executeRequest(t, repl, next, http.MethodPut, "/"+file, body, map[string]string{
			"Content-Type": "text/plain",
		})
		assertStatus(t, res.Code, http.StatusBadGateway)
		upstreamA.assertMissing(t, file)
		upstreamB.assertMissing(t, file)
		assertAdminJobCount(t, repl, 0)
	})

	if files, err := os.ReadDir(queueDir); err != nil {
		t.Fatalf("ReadDir(%q): %v", queueDir, err)
	} else if len(files) != 0 {
		t.Fatalf("queue dir not empty: %d entries", len(files))
	}
}

func TestProvisionDefaults(t *testing.T) {
	t.Log("checking Provision defaults")
	repl := &wr.WriteReplication{
		Upstreams: []string{"http://example.invalid"},
		QueueDir:  newEnvTempDir(t, "WRITE_REPLICATION_TEST_TMPDIR", "provision-"),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	caddyCtx := caddy.Context{Context: ctx}
	if err := repl.Provision(caddyCtx); err != nil {
		t.Fatalf("Provision(): %v", err)
	}

	if repl.AdminPath != "/.status" {
		t.Fatalf("AdminPath = %q", repl.AdminPath)
	}
	if repl.RetryInterval == 0 || repl.Timeout == 0 {
		t.Fatalf("defaults not populated: retry=%v timeout=%v", repl.RetryInterval, repl.Timeout)
	}
}

type testBackend struct {
	t   *testing.T
	dir string
	url string
	mu  sync.Mutex
}

func newTestBackend(t *testing.T, host string) *testBackend {
	t.Helper()
	dir := newEnvTempDir(t, "WRITE_REPLICATION_TEST_TMPDIR", "backend-")
	t.Logf("creating test backend for %s in %s", host, dir)
	return &testBackend{
		t:   t,
		dir: dir,
		url: "http://" + host,
	}
}

func (b *testBackend) URL() string {
	return b.url
}

func (b *testBackend) Host() string {
	parsed, err := url.Parse(b.url)
	if err != nil {
		b.t.Fatalf("Parse(%q): %v", b.url, err)
	}
	return parsed.Host
}

func (b *testBackend) SetHealthy(healthy bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	marker := filepath.Join(b.dir, "DOWN")
	if healthy {
		_ = os.Remove(marker)
		return
	}
	_ = os.WriteFile(marker, []byte("down"), 0o644)
}

func (b *testBackend) handle(w http.ResponseWriter, req *http.Request) {
	if b.isDown() {
		http.Error(w, "backend unavailable", http.StatusServiceUnavailable)
		return
	}

	switch req.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(req.Body)
		if err := b.writeFile(req.URL.Path, string(body)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "created")

	case http.MethodGet:
		body, err := b.readFile(req.URL.Path)
		if err != nil {
			http.NotFound(w, req)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)

	case "COPY":
		body, err := b.readFile(req.URL.Path)
		if err != nil {
			http.NotFound(w, req)
			return
		}
		if err := b.writeFile(destinationPath(req.Header.Get("Destination")), body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "copied")

	case "MOVE":
		body, err := b.readFile(req.URL.Path)
		if err != nil {
			http.NotFound(w, req)
			return
		}
		if err := b.writeFile(destinationPath(req.Header.Get("Destination")), body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := os.Remove(b.filePath(req.URL.Path)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "moved")

	case "PROPFIND":
		w.Header().Set("Content-Type", "text/xml; charset=utf-8")
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><D:multistatus xmlns:D="DAV:"></D:multistatus>`)

	default:
		http.Error(w, "unsupported method", http.StatusMethodNotAllowed)
	}
}

func (b *testBackend) isDown() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, err := os.Stat(filepath.Join(b.dir, "DOWN"))
	return err == nil
}

func (b *testBackend) filePath(requestPath string) string {
	clean := strings.TrimPrefix(requestPath, "/")
	return filepath.Join(b.dir, filepath.FromSlash(clean))
}

func (b *testBackend) writeFile(requestPath string, body string) error {
	path := b.filePath(requestPath)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(body), 0o644)
}

func (b *testBackend) readFile(requestPath string) (string, error) {
	data, err := os.ReadFile(b.filePath(requestPath))
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func (b *testBackend) assertContent(t *testing.T, requestPath string, want string) {
	t.Helper()
	got, err := b.readFile("/" + strings.TrimPrefix(requestPath, "/"))
	if err != nil {
		t.Fatalf("read %q: %v", requestPath, err)
	}
	if got != want {
		t.Fatalf("content %q = %q, want %q", requestPath, got, want)
	}
}

func (b *testBackend) assertMissing(t *testing.T, requestPath string) {
	t.Helper()
	if _, err := os.Stat(b.filePath("/" + strings.TrimPrefix(requestPath, "/"))); err == nil {
		t.Fatalf("expected %q to be missing", requestPath)
	} else if !os.IsNotExist(err) {
		t.Fatalf("stat %q: %v", requestPath, err)
	}
}

type testNextHandler struct {
	backend *testBackend
}

func (h testNextHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) error {
	rr := httptest.NewRecorder()
	h.backend.handle(rr, req)
	for key, values := range rr.Header() {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(rr.Code)
	_, _ = io.Copy(w, rr.Body)
	return nil
}

type testTransport struct {
	backends map[string]*testBackend
}

func (t testTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	backend, ok := t.backends[req.URL.Host]
	if !ok {
		return nil, &url.Error{
			Op:  req.Method,
			URL: req.URL.String(),
			Err: os.ErrNotExist,
		}
	}

	rr := httptest.NewRecorder()
	backend.handle(rr, req)

	res := rr.Result()
	res.Request = req
	return res, nil
}

func executeRequest(t *testing.T, repl *wr.WriteReplication, next testNextHandler, method string, targetPath string, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "http://example.test"+targetPath, strings.NewReader(body))
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	res := httptest.NewRecorder()
	if err := repl.ServeHTTP(res, req, next); err != nil {
		t.Fatalf("ServeHTTP(%s %s): %v", method, targetPath, err)
	}
	return res
}

func flushNow(t *testing.T, repl *wr.WriteReplication) {
	t.Helper()
	if err := repl.FlushPending(); err != nil {
		t.Fatalf("flush(): %v", err)
	}
}

func assertAdminJobCount(t *testing.T, repl *wr.WriteReplication, want int) {
	t.Helper()
	res := executeRequest(t, repl, testNextHandler{}, http.MethodGet, repl.AdminPath, "", map[string]string{
		"Accept": "application/json",
	})
	assertStatus(t, res.Code, http.StatusOK)
	assertContains(t, res.Body.String(), `"total_jobs": `+strconv.Itoa(want))
}

func assertAdminPending(t *testing.T, repl *wr.WriteReplication, path string, size int64) {
	t.Helper()

	jsonRes := executeRequest(t, repl, testNextHandler{}, http.MethodGet, repl.AdminPath, "", map[string]string{
		"Accept": "application/json",
	})
	assertStatus(t, jsonRes.Code, http.StatusOK)
	assertContains(t, jsonRes.Body.String(), `"pending_jobs": 1`)
	assertContains(t, jsonRes.Body.String(), path)
	assertContains(t, jsonRes.Body.String(), `"pending_targets"`)
	assertContains(t, jsonRes.Body.String(), `"upstream_count": 2`)
	assertContains(t, jsonRes.Body.String(), `"healthy": false`)

	htmlRes := executeRequest(t, repl, testNextHandler{}, http.MethodGet, repl.AdminPath, "", map[string]string{
		"Accept": "text/html",
	})
	assertStatus(t, htmlRes.Code, http.StatusOK)
	assertContains(t, htmlRes.Body.String(), "Statusübersicht")
	assertContains(t, htmlRes.Body.String(), "Details laden")
	assertContains(t, htmlRes.Body.String(), path)
	assertContains(t, htmlRes.Body.String(), "down")

	jobID := queuedJobID(t, repl.QueueDir)
	detailRes := executeRequest(t, repl, testNextHandler{}, http.MethodGet, repl.AdminPath+"?job="+jobID+"&details=1", "", map[string]string{
		"Accept": "application/json",
	})
	assertStatus(t, detailRes.Code, http.StatusOK)
	assertContains(t, detailRes.Body.String(), `"body_size": `+strconv.FormatInt(size, 10))
	assertContains(t, detailRes.Body.String(), `"body_exists": true`)
}

func destinationPath(raw string) string {
	if raw == "" {
		return ""
	}
	destURL, err := url.Parse(raw)
	if err != nil || destURL.Path == "" {
		return raw
	}
	return destURL.Path
}

func assertStatus(t *testing.T, got int, want int) {
	t.Helper()
	if got != want {
		t.Fatalf("status = %d, want %d", got, want)
	}
}

func assertAnyStatus(t *testing.T, got int, want ...int) {
	t.Helper()
	for _, candidate := range want {
		if got == candidate {
			return
		}
	}
	t.Fatalf("status = %d, want one of %v", got, want)
}

func assertContains(t *testing.T, body string, want string) {
	t.Helper()
	if !strings.Contains(body, want) {
		t.Fatalf("body missing %q\nbody=%s", want, body)
	}
}

func queuedJobID(t *testing.T, queueDir string) string {
	t.Helper()
	entries, err := os.ReadDir(queueDir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", queueDir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		return strings.TrimSuffix(entry.Name(), ".json")
	}
	t.Fatalf("no queued job found in %q", queueDir)
	return ""
}

func newEnvTempDir(t *testing.T, envKey string, prefix string) string {
	t.Helper()

	baseDir := strings.TrimSpace(os.Getenv(envKey))
	if baseDir == "" {
		baseDir = os.TempDir()
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", baseDir, err)
	}

	dir, err := os.MkdirTemp(baseDir, prefix)
	if err != nil {
		t.Fatalf("MkdirTemp(%q, %q): %v", baseDir, prefix, err)
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	t.Logf("using temp dir: %s", dir)
	return dir
}
