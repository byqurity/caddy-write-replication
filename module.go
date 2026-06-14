package writereplication

import (
	wrsrc "github.com/byqurity/caddy-write-replication/src"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/caddyserver/caddy/v2/caddyconfig/httpcaddyfile"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

type WriteReplication = wrsrc.WriteReplication
type AdminStatus = wrsrc.AdminStatus
type QueueSummary = wrsrc.QueueSummary
type JobStatus = wrsrc.JobStatus
type JobDetail = wrsrc.JobDetail
type JobDetailResponse = wrsrc.JobDetailResponse

func init() {
	caddy.RegisterModule(WriteReplication{})
	httpcaddyfile.RegisterHandlerDirective("write_replication", parseCaddyfile)
}

func parseCaddyfile(h httpcaddyfile.Helper) (caddyhttp.MiddlewareHandler, error) {
	var r WriteReplication
	err := r.UnmarshalCaddyfile(h.Dispenser)
	return &r, err
}

var _ caddyfile.Unmarshaler = (*WriteReplication)(nil)
