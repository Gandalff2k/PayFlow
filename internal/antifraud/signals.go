package antifraud

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// gather is one round trip for every Redis signal of a check:
//   - velocity: per counted key a sorted set of members scored by when each was last seen; old
//     members are dropped, this payment's member is added (a card for distinct_cards, the payment
//     for attempts; declines are added by the payments.events consumer), and each window a rule
//     needs is counted;
//   - links: the payment's card, device and email are linked to each other, then the graph is
//     searched from them, hop by hop, for an entity on the blocklist mirror. Each hop reads at
//     most fanout members of a node, so one busy entity cannot make a check slow.
//
// It runs as one script, so two checks of one device cannot both read a count before either adds
// to it. Keys are built inside the script, so it needs a single Redis, not a cluster.
var gather = redis.NewScript(`
local a = cjson.decode(ARGV[1])
local now = a.now
local out = {0, 0}
for _, c in ipairs(a.counters) do
  redis.call('ZREMRANGEBYSCORE', c.key, '-inf', now - c.retention)
  if c.member ~= '' then
    redis.call('ZADD', c.key, now, c.member)
    redis.call('PEXPIRE', c.key, c.retention)
  end
  for _, w in ipairs(c.windows) do
    table.insert(out, redis.call('ZCOUNT', c.key, '(' .. (now - w), '+inf'))
  end
end
local nodes = a.nodes
for i = 1, #nodes do
  local k = 'af:l:' .. nodes[i]
  for j = 1, #nodes do
    if i ~= j then redis.call('SADD', k, nodes[j]) end
  end
  if #nodes > 1 then redis.call('PEXPIRE', k, a.link_ttl) end
end
if a.max_hops > 0 then
  local seen = {}
  for _, n in ipairs(nodes) do seen[n] = true end
  local frontier = nodes
  for hop = 1, a.max_hops do
    local nextf = {}
    for _, n in ipairs(frontier) do
      local k = 'af:l:' .. n
      if redis.call('SCARD', k) > a.fanout then out[2] = 1 end
      for _, m in ipairs(redis.call('SRANDMEMBER', k, a.fanout)) do
        if not seen[m] then
          seen[m] = true
          if redis.call('SISMEMBER', 'af:blocked', m) == 1 then
            out[1] = hop
            return out
          end
          table.insert(nextf, m)
        end
      end
    end
    frontier = nextf
  end
end
return out
`)

const blockedKey = "af:blocked"

type RedisSignals struct {
	rdb     *redis.Client
	linkTTL time.Duration
	fanout  int
}

func NewRedisSignals(rdb *redis.Client, linkTTL time.Duration, fanout int) *RedisSignals {
	return &RedisSignals{rdb: rdb, linkTTL: linkTTL, fanout: fanout}
}

type counterArg struct {
	Key       string  `json:"key"`
	Member    string  `json:"member"`
	Retention int64   `json:"retention"`
	Windows   []int64 `json:"windows"`
}

// Lists go as [] when empty (never null): the script iterates them.
type gatherArgs struct {
	Now     int64        `json:"now"`
	Count   []counterArg `json:"counters"`
	Nodes   []string     `json:"nodes"`
	MaxHops int          `json:"max_hops"`
	Fanout  int          `json:"fanout"`
	LinkTTL int64        `json:"link_ttl"`
}

// Gathered is what Redis said about one check.
type Gathered struct {
	Counts   map[counter]int
	LinkHops int
	// FanoutCapped: the search skipped members of a node with more links than the cap.
	FanoutCapped bool
}

func entityValues(req Request) map[string]string {
	return map[string]string{EntityCard: req.Card(), EntityDevice: req.DeviceID, EntityIP: req.IP, EntityEmail: req.Email}
}

func velocityKey(key, count, value string) string {
	return "af:v:" + key + ":" + count + ":" + value
}

func (r *RedisSignals) Gather(ctx context.Context, now time.Time, req Request, rs *Ruleset) (Gathered, error) {
	values := entityValues(req)
	args := gatherArgs{Now: now.UnixMilli(), Count: []counterArg{}, Nodes: []string{}, MaxHops: rs.linkHops, Fanout: r.fanout, LinkTTL: r.linkTTL.Milliseconds()}
	type slot struct {
		c counter
		i int
	}
	var order []slot
	byKey := map[string]int{}
	for _, c := range rs.counters {
		value := values[c.Key]
		if value == "" {
			continue
		}
		key := velocityKey(c.Key, c.Count, value)
		idx, ok := byKey[key]
		if !ok {
			member := ""
			switch c.Count {
			case CountDistinctCards:
				member = req.Card()
			case CountAttempts:
				member = req.PaymentID.String()
			}
			idx = len(args.Count)
			byKey[key] = idx
			args.Count = append(args.Count, counterArg{Key: key, Member: member, Retention: rs.retention(c.Key, c.Count).Milliseconds()})
		}
		args.Count[idx].Windows = append(args.Count[idx].Windows, c.Window.Milliseconds())
		order = append(order, slot{c: c, i: idx})
	}
	for _, kind := range []string{EntityCard, EntityDevice, EntityEmail} {
		if v := values[kind]; v != "" {
			args.Nodes = append(args.Nodes, kind+":"+v)
		}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return Gathered{}, fmt.Errorf("signals: %w", err)
	}
	res, err := gather.Run(ctx, r.rdb, nil, string(raw)).Int64Slice()
	if err != nil {
		return Gathered{}, fmt.Errorf("signals: %w", err)
	}
	out := Gathered{Counts: map[counter]int{}, LinkHops: int(res[0]), FanoutCapped: res[1] == 1}
	// Counts come back in the order the windows were sent, key by key.
	pos := 2
	offsets := make([]int, len(args.Count))
	for i, c := range args.Count {
		offsets[i] = pos
		pos += len(c.Windows)
	}
	next := make([]int, len(args.Count))
	for _, s := range order {
		out.Counts[s.c] = int(res[offsets[s.i]+next[s.i]])
		next[s.i]++
	}
	return out, nil
}

// AddDecline counts a bank's decline under each of the payment's entities that a declines rule
// may count. The payment is the member, so a redelivered event counts once.
func (r *RedisSignals) AddDecline(ctx context.Context, at time.Time, paymentID string, values map[string]string, retention time.Duration) error {
	pipe := r.rdb.Pipeline()
	for _, key := range []string{EntityCard, EntityDevice, EntityIP, EntityEmail} {
		v := values[key]
		if v == "" {
			continue
		}
		k := velocityKey(key, CountDeclines, v)
		pipe.ZAdd(ctx, k, redis.Z{Score: float64(at.UnixMilli()), Member: paymentID})
		pipe.PExpire(ctx, k, retention)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("add decline: %w", err)
	}
	return nil
}

// SyncBlocked makes the Redis mirror of the blocklist equal to blocked. Both replicas may run it
// at once; adding and removing the same members twice is harmless.
func (r *RedisSignals) SyncBlocked(ctx context.Context, blocked map[string]bool) error {
	current, err := r.rdb.SMembers(ctx, blockedKey).Result()
	if err != nil {
		return fmt.Errorf("blocked mirror: %w", err)
	}
	var add, remove []any
	have := map[string]bool{}
	for _, m := range current {
		have[m] = true
		if !blocked[m] {
			remove = append(remove, m)
		}
	}
	for m := range blocked {
		if !have[m] && !strings.HasPrefix(m, EntityIP+":") {
			add = append(add, m)
		}
	}
	if len(add) == 0 && len(remove) == 0 {
		return nil
	}
	pipe := r.rdb.Pipeline()
	if len(add) > 0 {
		pipe.SAdd(ctx, blockedKey, add...)
	}
	if len(remove) > 0 {
		pipe.SRem(ctx, blockedKey, remove...)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("blocked mirror: %w", err)
	}
	return nil
}
