package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/byqurity/caddy-write-replication/src/features/admin"
	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

func (WriteReplication) CaddyModule() caddy.ModuleInfo {
	return caddy.ModuleInfo{
		ID:  "http.handlers.write_replication",
		New: func() caddy.Module { return new(WriteReplication) },
	}
}

func (r *WriteReplication) Provision(ctx caddy.Context) error {
	r.ensureRuntime()

	if len(r.Upstreams) == 0 {
		return errors.New("at least one upstream is required")
	}

	if r.AdminPath == "" {
		r.AdminPath = "/.status"
	}

	if r.QueueDir == "" {
		r.QueueDir = "/var/lib/caddy/write-replication"
	}

	if r.RetryInterval == 0 {
		r.RetryInterval = caddy.Duration(10 * time.Second)
	}

	if r.Timeout == 0 {
		r.Timeout = caddy.Duration(60 * time.Second)
	}

	if err := os.MkdirAll(r.QueueDir, 0o700); err != nil {
		return err
	}

	if r.client == nil {
		r.client = &http.Client{Timeout: time.Duration(r.Timeout)}
	} else if r.client.Timeout == 0 {
		r.client.Timeout = time.Duration(r.Timeout)
	}

	go r.retryLoop(ctx)
	return nil
}

func (r *WriteReplication) ServeHTTP(w http.ResponseWriter, req *http.Request, next caddyhttp.Handler) error {
	r.ensureRuntime()

	if req.URL.Path == r.AdminPath {
		return admin.Serve(w, req, r)
	}

	if !shouldSync(req.Method) {
		return next.ServeHTTP(w, req)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	job, err := r.spool(req)
	if err != nil {
		http.Error(w, "local spool failed", http.StatusInsufficientStorage)
		return nil
	}

	if err := r.saveJob(job); err != nil {
		_ = r.deleteJob(job)
		http.Error(w, "local queue failed", http.StatusInsufficientStorage)
		return nil
	}

	okCount := 0
	firstStatus := 0
	var firstBody []byte

	for _, upstream := range r.Upstreams {
		status, body, err := r.push(upstream, job)
		if err == nil && status < 300 {
			okCount++
			job.Targets[upstream] = "done"
			r.logSync("SYNC OK", job, upstream, status)

			if firstStatus == 0 {
				firstStatus = status
				firstBody = body
			}
		} else {
			job.Targets[upstream] = "pending"
			r.logFailure("UPSTREAM FAILED", job, upstream, status, err)
		}

		job.Updated = time.Now()
		_ = r.saveJob(job)
	}

	job.Locked = false
	job.Updated = time.Now()
	_ = r.saveJob(job)

	switch {
	case okCount == 0:
		_ = r.deleteJob(job)
		log.Printf("SYNC FAILED %s %s", job.Method, job.Path)
		http.Error(w, "all backends failed", http.StatusBadGateway)
		return nil
	case okCount == len(r.Upstreams):
		_ = r.deleteJob(job)
	default:
		log.Printf("SYNC PARTIAL %s %s", job.Method, job.Path)
	}

	if firstStatus == 0 {
		firstStatus = http.StatusAccepted
	}

	w.WriteHeader(firstStatus)
	_, _ = w.Write(firstBody)
	return nil
}

func (r *WriteReplication) FlushPending() error {
	r.ensureRuntime()

	r.mu.Lock()
	defer r.mu.Unlock()
	return r.flush()
}

func (r *WriteReplication) SetHTTPClient(client *http.Client) {
	r.ensureRuntime()
	r.client = client
}

func (r *WriteReplication) LoadAdminStatus() (admin.AdminStatus, error) {
	r.ensureRuntime()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.collectAdminStatus()
}

func (r *WriteReplication) LoadJobDetail(jobID string) (admin.JobDetailResponse, error) {
	r.ensureRuntime()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.collectJobDetail(jobID)
}

func (r *WriteReplication) ensureRuntime() {
	if r.mu == nil {
		r.mu = &sync.Mutex{}
	}
	if r.client == nil {
		r.client = &http.Client{}
	}
}

func (r *WriteReplication) spool(req *http.Request) (Job, error) {
	id := time.Now().UTC().Format("20060102T150405.000000000")
	bodyFile := filepath.Join(r.QueueDir, id+".body")

	f, err := os.OpenFile(bodyFile, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	if err != nil {
		return Job{}, err
	}

	_, copyErr := io.Copy(f, req.Body)
	closeErr := f.Close()

	if copyErr != nil || closeErr != nil {
		_ = os.Remove(bodyFile)
		if copyErr != nil {
			return Job{}, copyErr
		}
		return Job{}, closeErr
	}

	targets := make(map[string]string, len(r.Upstreams))
	for _, upstream := range r.Upstreams {
		targets[upstream] = "pending"
	}

	now := time.Now()
	return Job{
		ID:      id,
		Method:  req.Method,
		Path:    req.URL.Path,
		Query:   req.URL.RawQuery,
		Headers: cleanHeader(req.Header),
		Body:    bodyFile,
		Targets: targets,
		Locked:  true,
		Created: now,
		Updated: now,
	}, nil
}

func (r *WriteReplication) push(upstream string, job Job) (int, []byte, error) {
	f, err := os.Open(job.Body)
	if err != nil {
		return 0, nil, err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return 0, nil, err
	}

	u, err := makeURL(upstream, job.Path, job.Query)
	if err != nil {
		return 0, nil, err
	}

	req, err := http.NewRequest(job.Method, u, f)
	if err != nil {
		return 0, nil, err
	}

	req.Header = cleanHeader(job.Headers)
	if destination := rewriteDestination(upstream, job.Headers.Get("Destination")); destination != "" {
		req.Header.Set("Destination", destination)
	}
	req.ContentLength = stat.Size()

	res, err := r.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(res.Body, 64*1024))
	return res.StatusCode, body, nil
}

func (r *WriteReplication) retryLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(r.RetryInterval))
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = r.FlushPending()
		}
	}
}

func (r *WriteReplication) flush() error {
	files, err := os.ReadDir(r.QueueDir)
	if err != nil {
		return err
	}

	for _, file := range files {
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".json") {
			continue
		}

		job, err := r.readJob(filepath.Join(r.QueueDir, file.Name()))
		if err != nil || job.Locked {
			continue
		}

		for upstream, state := range job.Targets {
			if state == "done" {
				continue
			}

			status, _, err := r.push(upstream, job)
			if err == nil && status < 300 {
				job.Targets[upstream] = "done"
				job.Updated = time.Now()
				_ = r.saveJob(job)
				r.logSync("RESYNCED", job, upstream, status)
			} else {
				r.logFailure("RESYNC FAILED", job, upstream, status, err)
			}
		}

		if allDone(job) {
			_ = r.deleteJob(job)
		}
	}

	return nil
}

func (r *WriteReplication) readJob(path string) (Job, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Job{}, err
	}

	var job Job
	if err := json.Unmarshal(data, &job); err != nil {
		return Job{}, err
	}

	return job, nil
}

func (r *WriteReplication) saveJob(job Job) error {
	data, err := json.MarshalIndent(job, "", "  ")
	if err != nil {
		return err
	}

	path := filepath.Join(r.QueueDir, job.ID+".json")
	tmp := path + ".tmp"

	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}

	return os.Rename(tmp, path)
}

func (r *WriteReplication) deleteJob(job Job) error {
	_ = os.Remove(filepath.Join(r.QueueDir, job.ID+".json"))
	_ = os.Remove(filepath.Join(r.QueueDir, job.ID+".json.tmp"))
	return os.Remove(job.Body)
}

func (r *WriteReplication) collectAdminStatus() (admin.AdminStatus, error) {
	files, err := os.ReadDir(r.QueueDir)
	if err != nil {
		return admin.AdminStatus{}, err
	}

	jobs := make([]admin.JobStatus, 0)
	summary := admin.QueueSummary{}

	for _, file := range files {
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".json") {
			continue
		}

		job, err := r.readJob(filepath.Join(r.QueueDir, file.Name()))
		if err != nil {
			continue
		}

		jobStatus := toJobStatus(job)
		jobs = append(jobs, jobStatus)
		summary.TotalJobs++
		if jobStatus.Locked {
			summary.LockedJobs++
		}
		if len(jobStatus.PendingTargets) > 0 {
			summary.PendingJobs++
			summary.PendingTargets += len(jobStatus.PendingTargets)
		}
		summary.DoneTargets += len(jobStatus.DoneTargets)
	}

	sort.Slice(jobs, func(i, j int) bool {
		return jobs[i].ID < jobs[j].ID
	})

	return admin.AdminStatus{
		GeneratedAt:   time.Now(),
		AdminPath:     r.AdminPath,
		QueueDir:      r.QueueDir,
		Upstreams:     r.collectUpstreamHealth(),
		UpstreamCount: len(r.Upstreams),
		Summary:       summary,
		Jobs:          jobs,
	}, nil
}

func (r *WriteReplication) collectUpstreamHealth() []admin.UpstreamStatus {
	out := make([]admin.UpstreamStatus, 0, len(r.Upstreams))
	for _, upstream := range r.Upstreams {
		status := admin.UpstreamStatus{
			URL:     upstream,
			Healthy: false,
			State:   "down",
		}

		req, err := http.NewRequest("PROPFIND", upstream, nil)
		if err != nil {
			status.Error = err.Error()
			out = append(out, status)
			continue
		}
		req.Header.Set("Depth", "0")

		res, err := r.client.Do(req)
		if err != nil {
			status.Error = err.Error()
			out = append(out, status)
			continue
		}
		_ = res.Body.Close()

		if res.StatusCode < 500 {
			status.Healthy = true
			status.State = "up"
		} else {
			status.Error = fmt.Sprintf("HTTP %d", res.StatusCode)
		}

		out = append(out, status)
	}
	return out
}

func (r *WriteReplication) collectJobDetail(jobID string) (admin.JobDetailResponse, error) {
	job, err := r.readJob(filepath.Join(r.QueueDir, jobID+".json"))
	if err != nil {
		return admin.JobDetailResponse{}, err
	}

	info, statErr := os.Stat(job.Body)
	bodyExists := statErr == nil
	var bodySize int64
	if statErr == nil {
		bodySize = info.Size()
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return admin.JobDetailResponse{}, statErr
	}

	return admin.JobDetailResponse{
		GeneratedAt: time.Now(),
		QueueDir:    r.QueueDir,
		Job: admin.JobDetail{
			JobStatus:  toJobStatus(job),
			BodyPath:   job.Body,
			BodySize:   bodySize,
			BodyExists: bodyExists,
		},
	}, nil
}

func toJobStatus(job Job) admin.JobStatus {
	status := admin.JobStatus{
		ID:      job.ID,
		Method:  job.Method,
		Path:    job.Path,
		Query:   job.Query,
		Locked:  job.Locked,
		Created: job.Created,
		Updated: job.Updated,
		Targets: cloneTargets(job.Targets),
	}

	for upstream, state := range job.Targets {
		switch state {
		case "done":
			status.DoneTargets = append(status.DoneTargets, upstream)
		default:
			status.PendingTargets = append(status.PendingTargets, upstream)
		}
	}

	sort.Strings(status.DoneTargets)
	sort.Strings(status.PendingTargets)
	return status
}

func cloneTargets(targets map[string]string) map[string]string {
	out := make(map[string]string, len(targets))
	for upstream, state := range targets {
		out[upstream] = state
	}
	return out
}

func allDone(job Job) bool {
	for _, state := range job.Targets {
		if state != "done" {
			return false
		}
	}
	return true
}

func shouldSync(method string) bool {
	switch strings.ToUpper(method) {
	case "PUT", "DELETE", "MKCOL", "MOVE", "COPY", "PROPPATCH", "LOCK", "UNLOCK", "PATCH":
		return true
	default:
		return false
	}
}

func makeURL(upstream string, path string, query string) (string, error) {
	u, err := url.Parse(upstream)
	if err != nil {
		return "", err
	}

	u.Path = joinPath(u.Path, path)
	u.RawQuery = query
	return u.String(), nil
}

func joinPath(a string, b string) string {
	if a == "" || a == "/" {
		return b
	}
	if b == "" || b == "/" {
		return a
	}
	if strings.HasSuffix(a, "/") && strings.HasPrefix(b, "/") {
		return a + strings.TrimPrefix(b, "/")
	}
	if !strings.HasSuffix(a, "/") && !strings.HasPrefix(b, "/") {
		return a + "/" + b
	}
	return a + b
}

func cleanHeader(h http.Header) http.Header {
	out := h.Clone()
	out.Del("Connection")
	out.Del("Keep-Alive")
	out.Del("Proxy-Authenticate")
	out.Del("Proxy-Authorization")
	out.Del("Te")
	out.Del("Trailer")
	out.Del("Transfer-Encoding")
	out.Del("Upgrade")
	return out
}

func rewriteDestination(upstream string, destination string) string {
	if destination == "" {
		return ""
	}

	destURL, err := url.Parse(destination)
	if err != nil || destURL.Scheme == "" || destURL.Host == "" {
		return destination
	}

	upstreamURL, err := url.Parse(upstream)
	if err != nil || upstreamURL.Scheme == "" || upstreamURL.Host == "" {
		return destination
	}

	destURL.Scheme = upstreamURL.Scheme
	destURL.Host = upstreamURL.Host
	destURL.Path = joinPath(upstreamURL.Path, destURL.Path)
	return destURL.String()
}

func (r *WriteReplication) logSync(message string, job Job, upstream string, status int) {
	log.Printf("%s %s %s -> %s (%d)", message, job.Method, job.Path, upstream, status)
}

func (r *WriteReplication) logFailure(message string, job Job, upstream string, status int, err error) {
	if err != nil {
		log.Printf("%s %s %s -> %s (%d): %v", message, job.Method, job.Path, upstream, status, err)
		return
	}

	log.Printf("%s %s %s -> %s (%d)", message, job.Method, job.Path, upstream, status)
}
