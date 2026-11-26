package outbox

import (
	"errors"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/platform/config"
)

func RelayConfigFromEnv() (RelayConfig, error) {
	poll, err1 := config.Duration("RELAY_POLL_INTERVAL", 100*time.Millisecond)
	batch, err2 := config.Int("RELAY_BATCH_SIZE", 100)
	timeout, err3 := config.Duration("RELAY_PUBLISH_TIMEOUT", 5*time.Second)
	return RelayConfig{PollInterval: poll, BatchSize: batch, PublishTimeout: timeout}, errors.Join(err1, err2, err3)
}
