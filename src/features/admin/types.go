package admin

import "time"

type AdminStatus struct {
	GeneratedAt   time.Time        `json:"generated_at"`
	AdminPath     string           `json:"admin_path"`
	QueueDir      string           `json:"queue_dir"`
	Upstreams     []UpstreamStatus `json:"upstreams"`
	UpstreamCount int              `json:"upstream_count"`
	Summary       QueueSummary     `json:"summary"`
	Jobs          []JobStatus      `json:"jobs"`
}

type UpstreamStatus struct {
	URL     string `json:"url"`
	Healthy bool   `json:"healthy"`
	State   string `json:"state"`
	Error   string `json:"error,omitempty"`
}

type QueueSummary struct {
	TotalJobs      int `json:"total_jobs"`
	LockedJobs     int `json:"locked_jobs"`
	PendingJobs    int `json:"pending_jobs"`
	DoneTargets    int `json:"done_targets"`
	PendingTargets int `json:"pending_targets"`
}

type JobStatus struct {
	ID             string            `json:"id"`
	Method         string            `json:"method"`
	Path           string            `json:"path"`
	Query          string            `json:"query,omitempty"`
	Locked         bool              `json:"locked"`
	Created        time.Time         `json:"created"`
	Updated        time.Time         `json:"updated"`
	Targets        map[string]string `json:"targets"`
	PendingTargets []string          `json:"pending_targets"`
	DoneTargets    []string          `json:"done_targets"`
}

type JobDetailResponse struct {
	GeneratedAt time.Time `json:"generated_at"`
	QueueDir    string    `json:"queue_dir"`
	Job         JobDetail `json:"job"`
}

type JobDetail struct {
	JobStatus
	BodyPath   string `json:"body_path"`
	BodySize   int64  `json:"body_size"`
	BodyExists bool   `json:"body_exists"`
}
