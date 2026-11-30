package antifraud

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// countCards keeps, per signal key, a sorted set of cards (fingerprints) scored by when each was last
// seen: drop cards older than the window, add this one, read how many distinct cards are left,
// and let the key expire once the signal goes quiet. One script, so one round trip and no two
// checks of one device can both read the count before either adds its card.
var countCards = redis.NewScript(`
local now, window, card = tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3]
local out = {}
for i, key in ipairs(KEYS) do
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
  redis.call('ZADD', key, now, card)
  out[i] = redis.call('ZCARD', key)
  redis.call('PEXPIRE', key, window)
end
return out
`)

type Velocity struct {
	rdb    *redis.Client
	window time.Duration
}

func NewVelocity(rdb *redis.Client, window time.Duration) *Velocity {
	return &Velocity{rdb: rdb, window: window}
}

// Count records the card under the device and IP and returns how many distinct cards each has
// used within the window, this one included. A missing signal counts 0 and stores nothing.
func (v *Velocity) Count(ctx context.Context, now time.Time, card, device, ip string) (deviceCards, ipCards int, err error) {
	var keys []string
	if device != "" {
		keys = append(keys, "af:device:"+device)
	}
	if ip != "" {
		keys = append(keys, "af:ip:"+ip)
	}
	if len(keys) == 0 {
		return 0, 0, nil
	}
	counts, err := countCards.Run(ctx, v.rdb, keys, now.UnixMilli(), v.window.Milliseconds(), card).Int64Slice()
	if err != nil {
		return 0, 0, fmt.Errorf("count cards: %w", err)
	}
	i := 0
	if device != "" {
		deviceCards = int(counts[i])
		i++
	}
	if ip != "" {
		ipCards = int(counts[i])
	}
	return deviceCards, ipCards, nil
}
