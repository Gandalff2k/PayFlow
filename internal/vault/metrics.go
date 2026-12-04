package vault

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// cardsByKey reads vault_cards_by_key from the database at each scrape: the rotation's
// checklist asks whether any card is left on the old key, and only the table knows.
type cardsByKey struct {
	store *Store
	log   *slog.Logger
	desc  *prometheus.Desc
}

func NewCardsByKeyCollector(store *Store, log *slog.Logger) prometheus.Collector {
	return &cardsByKey{store: store, log: log, desc: prometheus.NewDesc(
		"vault_cards_by_key", "Stored cards by the key that seals them.", []string{"key_id"}, nil)}
}

func (c *cardsByKey) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *cardsByKey) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	counts, err := c.store.CardsByKey(ctx)
	if err != nil {
		c.log.Warn("vault_cards_by_key not collected", slog.Any("error", err))
		return
	}
	for id, n := range counts {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(n), id)
	}
}
