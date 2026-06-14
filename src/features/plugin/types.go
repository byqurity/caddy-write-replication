package plugin

import (
	"net/http"
	"sync"
	"time"

	"github.com/caddyserver/caddy/v2"
)

type WriteReplication struct {
	Upstreams     []string       `json:"upstreams,omitempty"`
	AdminPath     string         `json:"admin_path,omitempty"`
	QueueDir      string         `json:"queue_dir,omitempty"`
	RetryInterval caddy.Duration `json:"retry_interval,omitempty"`
	Timeout       caddy.Duration `json:"timeout,omitempty"`

	client *http.Client
	mu     *sync.Mutex
}

type Job struct {
	ID      string            `json:"id"`
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Query   string            `json:"query"`
	Headers http.Header       `json:"headers"`
	Body    string            `json:"body"`
	Targets map[string]string `json:"targets"`
	Locked  bool              `json:"locked"`
	Created time.Time         `json:"created"`
	Updated time.Time         `json:"updated"`
}
