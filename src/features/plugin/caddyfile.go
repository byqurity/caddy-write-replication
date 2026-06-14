package plugin

import (
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
)

func (r *WriteReplication) UnmarshalCaddyfile(d *caddyfile.Dispenser) error {
	for d.Next() {
		r.Upstreams = append(r.Upstreams, d.RemainingArgs()...)

		for d.NextBlock(0) {
			switch d.Val() {
			case "admin_path":
				if !d.NextArg() {
					return d.ArgErr()
				}
				r.AdminPath = d.Val()

			case "queue":
				if !d.NextArg() {
					return d.ArgErr()
				}
				r.QueueDir = d.Val()

			case "retry_interval":
				if !d.NextArg() {
					return d.ArgErr()
				}
				dur, err := time.ParseDuration(d.Val())
				if err != nil {
					return err
				}
				r.RetryInterval = caddy.Duration(dur)

			case "timeout":
				if !d.NextArg() {
					return d.ArgErr()
				}
				dur, err := time.ParseDuration(d.Val())
				if err != nil {
					return err
				}
				r.Timeout = caddy.Duration(dur)

			default:
				return d.Errf("unknown option: %s", d.Val())
			}
		}
	}

	return nil
}
