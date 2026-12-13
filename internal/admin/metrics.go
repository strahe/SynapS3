package admin

import (
	"math"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	metricsCollectionTasks   = "tasks"
	metricsCollectionObjects = "objects"
)

// newUnreadGauge registers a gauge that reports NaN until it is first set, so
// an alert on a balance or runway cannot fire before the wallet has been read.
func newUnreadGauge(opts prometheus.GaugeOpts) prometheus.Gauge {
	gauge := promauto.NewGauge(opts)
	gauge.Set(math.NaN())
	return gauge
}

// newCollectionGauge registers a gauge with a series for each collection, so a
// collection that has never succeeded reports 0 instead of no series.
func newCollectionGauge(opts prometheus.GaugeOpts) *prometheus.GaugeVec {
	gauge := promauto.NewGaugeVec(opts, []string{"collection"})
	for _, collection := range []string{metricsCollectionTasks, metricsCollectionObjects} {
		gauge.WithLabelValues(collection)
	}
	return gauge
}

var (
	DatabaseMetricsCollectionSuccess = newCollectionGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "database_metrics", Name: "collection_success",
		Help: "Whether the most recent collection of task or object metrics succeeded",
	})
	DatabaseMetricsLastSuccess = newCollectionGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "database_metrics", Name: "last_success_timestamp_seconds",
		Help: "Unix timestamp of the last successful collection of task or object metrics",
	})
	// ObjectOperationsTotal counts S3 object operations by type and status.
	ObjectOperationsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "synaps3",
		Subsystem: "backend",
		Name:      "object_operations_total",
		Help:      "Total S3 object operations by type and status",
	}, []string{"operation", "status"})

	// CacheUsedBytes tracks current cache usage in bytes.
	CacheUsedBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "synaps3",
		Subsystem: "cache",
		Name:      "used_bytes",
		Help:      "Current cache usage in bytes",
	})

	// CacheHitsTotal counts cache hits (object found locally).
	CacheHitsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "synaps3",
		Subsystem: "cache",
		Name:      "hits_total",
		Help:      "Total cache hits (object found locally)",
	})

	// CacheMissesTotal counts cache misses (object not found locally).
	CacheMissesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "synaps3",
		Subsystem: "cache",
		Name:      "misses_total",
		Help:      "Total cache misses (object not found locally)",
	})

	// CacheLRUEvictionPaused reports whether LRU eviction is paused because
	// recent cache access has not been saved.
	CacheLRUEvictionPaused = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "synaps3",
		Subsystem: "cache",
		Name:      "lru_eviction_paused",
		Help:      "Whether LRU cache eviction is paused because recent cache access has not been saved",
	})

	CacheDeletionDeferredTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "synaps3",
		Subsystem: "cache",
		Name:      "deletion_deferred_total",
		Help:      "Task runs that postponed removing cached data because it was in use, by task type",
	}, []string{"type"})

	// TaskQueueDepth tracks active task count by type and status.
	TaskQueueDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "synaps3",
		Subsystem: "task",
		Name:      "queue_depth",
		Help:      "Number of tasks by type and status",
	}, []string{"type", "status"})

	WalletFILBalance = newUnreadGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "wallet", Name: "fil_balance",
		Help: "FIL held by the wallet address for gas",
	})
	WalletUSDFCBalance = newUnreadGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "wallet", Name: "usdfc_balance",
		Help: "USDFC held by the wallet address outside the payment account",
	})
	PaymentAccountFunds = newUnreadGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "payment_account", Name: "funds_usdfc",
		Help: "USDFC deposited in the payment account",
	})
	PaymentAccountAvailableFunds = newUnreadGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "payment_account", Name: "available_funds_usdfc",
		Help: "USDFC in the payment account that is not locked for storage payments",
	})
	PaymentAccountSpendPerDay = newUnreadGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "payment_account", Name: "spend_usdfc_per_day",
		Help: "USDFC the payment account pays storage providers per day",
	})
	PaymentAccountRunwaySeconds = newUnreadGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "payment_account", Name: "runway_seconds",
		Help: "Seconds until the payment account can no longer pay at the current rate; +Inf when nothing is being paid",
	})
	WalletMetricsCollectionSuccess = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "wallet_metrics", Name: "collection_success",
		Help: "Whether the most recent wallet metrics collection read every value",
	})
	WalletMetricsLastSuccess = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "synaps3", Subsystem: "wallet_metrics", Name: "last_success_timestamp_seconds",
		Help: "Unix timestamp of the last complete wallet metrics collection",
	})

	// ObjectStateDistribution tracks object count by state.
	ObjectStateDistribution = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "synaps3",
		Subsystem: "object",
		Name:      "state_distribution",
		Help:      "Number of objects by state",
	}, []string{"state"})
)
