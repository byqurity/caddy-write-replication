package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	wr "github.com/byqurity/caddy-write-replication"
	"github.com/caddyserver/caddy/v2"
)

func main() {
	listenAddr := envOr("WRITE_REPLICATION_LOCAL_LISTEN", "127.0.0.1:8080")
	queueDir := envOr("WRITE_REPLICATION_LOCAL_QUEUE", filepath.Join(os.TempDir(), "write-replication-local-queue"))
	upstreamCount := envIntOr("WRITE_REPLICATION_LOCAL_UPSTREAMS", 2)
	if upstreamCount < 1 {
		log.Fatalf("WRITE_REPLICATION_LOCAL_UPSTREAMS must be >= 1, got %d", upstreamCount)
	}
	if err := os.MkdirAll(queueDir, 0o755); err != nil {
		log.Fatalf("mkdir queue dir: %v", err)
	}

	upstreams := make([]string, 0, upstreamCount)
	for i := 1; i <= upstreamCount; i++ {
		upstreams = append(upstreams, startBackend(fmt.Sprintf("upstream-%d", i)))
	}
	configPath := writeDefaultCaddyfile(listenAddr, queueDir, upstreams)

	repl := &wr.WriteReplication{
		Upstreams: upstreams,
		AdminPath: "/.status",
		QueueDir:  queueDir,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := repl.Provision(caddy.Context{Context: ctx}); err != nil {
		log.Fatalf("provision write_replication: %v", err)
	}

	next := localNextHandler{proxy: httputil.NewSingleHostReverseProxy(mustParseURL(upstreams[0]))}
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if err := repl.ServeHTTP(w, req, next); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})

	log.Printf("local demo starting")
	log.Printf("status ui: http://%s/.status", listenAddr)
	log.Printf("queue dir: %s", queueDir)
	log.Printf("upstreams: %d", upstreamCount)
	log.Printf("default caddyfile: %s", configPath)
	log.Printf("example upload: curl -X PUT http://%s/demo.txt --data 'hello'", listenAddr)
	log.Printf("example copy: curl -X COPY http://%s/demo.txt -H 'Destination: http://%s/demo-copy.txt'", listenAddr, listenAddr)

	server := &http.Server{
		Addr:    listenAddr,
		Handler: handler,
	}
	log.Fatal(server.ListenAndServe())
}

type localNextHandler struct {
	proxy *httputil.ReverseProxy
}

func (h localNextHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) error {
	h.proxy.ServeHTTP(w, req)
	return nil
}

func startBackend(name string) string {
	dir := mustMkdirTemp("write-replication-local-" + name + "-")
	mux := http.NewServeMux()
	log.Printf("%s backend dir: %s", name, dir)

	mux.HandleFunc("/", func(w http.ResponseWriter, req *http.Request) {
		if backendIsDown(dir) {
			http.Error(w, "backend unavailable", http.StatusServiceUnavailable)
			return
		}

		switch req.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(req.Body)
			writeBackendFile(dir, req.URL.Path, body)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("created"))
		case http.MethodGet:
			body, err := os.ReadFile(filepath.Join(dir, strings.TrimPrefix(req.URL.Path, "/")))
			if err != nil {
				http.NotFound(w, req)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		case "COPY":
			body, err := os.ReadFile(filepath.Join(dir, strings.TrimPrefix(req.URL.Path, "/")))
			if err != nil {
				http.NotFound(w, req)
				return
			}
			writeBackendFile(dir, destinationPath(req.Header.Get("Destination")), body)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("copied"))
		case "MOVE":
			sourcePath := filepath.Join(dir, strings.TrimPrefix(req.URL.Path, "/"))
			body, err := os.ReadFile(sourcePath)
			if err != nil {
				http.NotFound(w, req)
				return
			}
			_ = os.Remove(sourcePath)
			writeBackendFile(dir, destinationPath(req.Header.Get("Destination")), body)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("moved"))
		case "PROPFIND":
			w.Header().Set("Content-Type", "text/xml; charset=utf-8")
			w.WriteHeader(http.StatusMultiStatus)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><D:multistatus xmlns:D="DAV:"></D:multistatus>`)
		default:
			http.Error(w, "unsupported method", http.StatusMethodNotAllowed)
		}
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("listen %s: %v", name, err)
	}

	server := &http.Server{Handler: mux}
	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Fatalf("serve %s: %v", name, err)
		}
	}()

	addr := "http://" + listener.Addr().String()
	log.Printf("%s backend: %s", name, addr)
	return addr
}

func backendIsDown(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "DOWN"))
	return err == nil
}

func writeBackendFile(dir string, requestPath string, body []byte) {
	path := filepath.Join(dir, strings.TrimPrefix(requestPath, "/"))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		log.Fatalf("mkdir backend path: %v", err)
	}
	if err := os.WriteFile(path, body, 0o644); err != nil {
		log.Fatalf("write backend file: %v", err)
	}
}

func mustMkdirTemp(prefix string) string {
	dir, err := os.MkdirTemp(os.TempDir(), prefix)
	if err != nil {
		log.Fatalf("mkdir temp: %v", err)
	}
	return dir
}

func writeDefaultCaddyfile(listenAddr string, queueDir string, upstreams []string) string {
	replicationUpstreams := strings.Join(upstreams, " ")
	content := fmt.Sprintf(`{
	admin off
	auto_https off
}

:%s {
	log

	route {
		write_replication %s {
			admin_path /.status
			queue %s
			retry_interval 5s
			timeout 15s
		}

		reverse_proxy %s
	}
}
`, portOnly(listenAddr), replicationUpstreams, queueDir, upstreams[0])

	path := filepath.Join(os.TempDir(), "write-replication-local.Caddyfile")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		log.Fatalf("write caddyfile: %v", err)
	}
	return path
}

func destinationPath(raw string) string {
	if raw == "" {
		return ""
	}
	if req, err := http.NewRequest(http.MethodGet, raw, nil); err == nil && req.URL.Path != "" {
		return req.URL.Path
	}
	return raw
}

func mustParseURL(raw string) *url.URL {
	parsed, err := url.Parse(raw)
	if err != nil {
		log.Fatalf("parse url %q: %v", raw, err)
	}
	return parsed
}

func portOnly(addr string) string {
	if strings.Contains(addr, ":") {
		if _, port, err := net.SplitHostPort(addr); err == nil {
			return port
		}
	}
	return addr
}

func envOr(key string, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func envIntOr(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		log.Fatalf("%s must be an integer, got %q", key, value)
	}
	return parsed
}
