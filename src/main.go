package writereplicationsrc

import (
	adminfeature "github.com/byqurity/caddy-write-replication/src/features/admin"
	pluginfeature "github.com/byqurity/caddy-write-replication/src/features/plugin"
)

type WriteReplication = pluginfeature.WriteReplication
type AdminStatus = adminfeature.AdminStatus
type QueueSummary = adminfeature.QueueSummary
type JobStatus = adminfeature.JobStatus
type JobDetail = adminfeature.JobDetail
type JobDetailResponse = adminfeature.JobDetailResponse
