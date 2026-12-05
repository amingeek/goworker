package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var TasksEnqueued = promauto.NewCounter(prometheus.CounterOpts{
	Name: "goworker_tasks_enqueued_total",
	Help: "The total number of tasks pushed into the queue",
})
var TasksProcessed = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "goworker_tasks_processed_total",
	Help: "The total number of processed tasks by type and status",
}, []string{"type", "status"})

var QueueLength = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "goworker_queue_length",
	Help: "Current number of tasks waiting in the priority queue",
})

var TaskDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "goworker_task_duration_seconds",
	Help:    "Duration of task execution in seconds",
	Buckets: prometheus.DefBuckets,
}, []string{"type"})
