package controller

import "github.com/prometheus/client_golang/prometheus"

// Metrics are the Kubernetes input's own Prometheus metrics, beside the
// feed's and labelled as they are: by provider type, as configured, and drift
// source.
type Metrics struct {
	informers *prometheus.GaugeVec
}

// NewMetrics creates the metrics and registers them with reg, unless reg is
// nil.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{informers: prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "turf_watcher_informers",
		Help: "Informers running.",
	}, []string{"provider", "source"})}
	if reg != nil {
		reg.MustRegister(m.informers)
	}
	return m
}
