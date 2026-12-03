package controller

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
)

// Metrics are the watcher's Prometheus metrics, shared by every controller in
// the process and labelled by provider type as configured.
type Metrics struct {
	posts     *prometheus.CounterVec
	events    *prometheus.CounterVec
	refusals  *prometheus.CounterVec
	resyncs   *prometheus.CounterVec
	informers *prometheus.GaugeVec
	version   *prometheus.GaugeVec
	items     *prometheus.GaugeVec
}

// NewMetrics creates the metrics and registers them with reg, unless reg is
// nil.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		posts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "turf_watcher_posts_total",
			Help: "Batches posted to the engine, by outcome: ok, error, not_registered or unauthorized.",
		}, []string{"provider", "outcome"}),
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "turf_watcher_events_sent_total",
			Help: "CloudEvents the engine answered for, by type: signal, resync or heartbeat.",
		}, []string{"provider", "type"}),
		refusals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "turf_watcher_refusals_total",
			Help: "What the engine refused or could not place, by reason: not_registered and unauthorized count answers; " +
				"events_invalid, events_unbound, signals_invalid, signals_unknown and resync_invalid count events or items.",
		}, []string{"provider", "reason"}),
		resyncs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "turf_watcher_resyncs_total",
			Help: "Resyncs delivered, by cause: startup, watch_set, relist, list_failed, overflow, outage, periodic.",
		}, []string{"provider", "cause"}),
		informers: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "turf_watcher_informers",
			Help: "Informers running.",
		}, []string{"provider"}),
		version: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "turf_watcher_watch_set_version",
			Help: "The drift source's watch set version last applied.",
		}, []string{"provider"}),
		items: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "turf_watcher_watch_set_items",
			Help: "Identities in the watch set last applied.",
		}, []string{"provider"}),
	}
	if reg != nil {
		reg.MustRegister(m.posts, m.events, m.refusals, m.resyncs, m.informers, m.version, m.items)
	}
	return m
}

func (m *Metrics) post(provider string, err error, sent watcher.SentCounts) {
	outcome := "ok"
	switch {
	case errors.Is(err, watcher.ErrNotRegistered):
		outcome = "not_registered"
	case errors.Is(err, watcher.ErrUnauthorized):
		outcome = "unauthorized"
	case err != nil:
		outcome = "error"
	}
	m.posts.WithLabelValues(provider, outcome).Inc()
	m.events.WithLabelValues(provider, "signal").Add(float64(sent.Signals))
	m.events.WithLabelValues(provider, "resync").Add(float64(sent.Resyncs))
	m.events.WithLabelValues(provider, "heartbeat").Add(float64(sent.Heartbeats))
}

func (m *Metrics) answer(provider string, a watcher.Answer) {
	for reason, n := range map[string]int{
		"events_invalid":  a.Events.Invalid,
		"events_unbound":  a.Events.Unbound,
		"signals_invalid": a.Signals.Invalid,
		"signals_unknown": a.Signals.Unknown,
		"resync_invalid":  a.Resync.Invalid,
	} {
		if n > 0 {
			m.refusal(provider, reason, n)
		}
	}
}

func (m *Metrics) refusal(provider, reason string, n int) {
	m.refusals.WithLabelValues(provider, reason).Add(float64(n))
}

func (m *Metrics) resync(provider, cause string) {
	m.resyncs.WithLabelValues(provider, cause).Inc()
}

func (m *Metrics) informersRunning(provider string, n int) {
	m.informers.WithLabelValues(provider).Set(float64(n))
}

func (m *Metrics) watchSet(provider string, version int64, items int) {
	m.version.WithLabelValues(provider).Set(float64(version))
	m.items.WithLabelValues(provider).Set(float64(items))
}
