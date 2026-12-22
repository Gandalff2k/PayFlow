package antifraud

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/db"
)

// Ruleset is everything one check evaluates, loaded and compiled together and never changed
// after: a check that started on it ends on it.
type Ruleset struct {
	Version int64
	Active  []compiled
	Shadow  []compiled
	Scoring Scoring
	// Blocked holds "kind:value" for every blocklist entry.
	Blocked map[string]bool
	// counters is every velocity count an active or shadow rule needs, linkHops the deepest link
	// search one needs (0: none).
	counters []counter
	linkHops int
}

// withShadow is the active rules with every shadow version in place of its rule's active one: what
// the decision would be if the shadow versions were activated.
func (rs *Ruleset) withShadow() []compiled {
	out := make([]compiled, 0, len(rs.Active)+len(rs.Shadow))
	for _, a := range rs.Active {
		if !slices.ContainsFunc(rs.Shadow, func(s compiled) bool { return s.RuleID == a.RuleID }) {
			out = append(out, a)
		}
	}
	return append(out, rs.Shadow...)
}

func newRuleset(version int64, rules []Rule, sc Scoring, blocked []BlocklistEntry) (*Ruleset, error) {
	rs := &Ruleset{Version: version, Scoring: sc, Blocked: map[string]bool{}}
	seen := map[counter]bool{}
	for _, r := range rules {
		c, err := compile(r)
		if err != nil {
			return nil, err
		}
		switch r.Mode {
		case ModeActive:
			rs.Active = append(rs.Active, c)
		case ModeShadow:
			rs.Shadow = append(rs.Shadow, c)
		default:
			continue
		}
		switch c.Kind {
		case KindVelocity:
			if k := c.counter(); !seen[k] {
				seen[k] = true
				rs.counters = append(rs.counters, k)
			}
		case KindLink:
			rs.linkHops = max(rs.linkHops, c.link.MaxHops)
		}
	}
	for _, b := range blocked {
		rs.Blocked[b.Kind+":"+b.Value] = true
	}
	return rs, nil
}

// retention is how long a key's counted members must be kept: the longest window counting them.
func (rs *Ruleset) retention(key, count string) time.Duration {
	var d time.Duration
	for _, c := range rs.counters {
		if c.Key == key && c.Count == count {
			d = max(d, c.Window)
		}
	}
	return d
}

// Rules keeps the current ruleset. Every replica polls one version number and reloads when it
// changed, so a change made through any replica reaches all of them without a deploy.
type Rules struct {
	store   *Store
	mirror  BlockedMirror
	poll    time.Duration
	log     *slog.Logger
	current atomic.Pointer[Ruleset]

	version prometheus.Gauge
	reloads *prometheus.CounterVec
}

// BlockedMirror keeps a copy of the blocklist where the link search can read it.
type BlockedMirror interface {
	SyncBlocked(ctx context.Context, blocked map[string]bool) error
}

func NewRules(store *Store, mirror BlockedMirror, poll time.Duration, log *slog.Logger, reg prometheus.Registerer) *Rules {
	r := &Rules{
		store: store, mirror: mirror, poll: poll, log: log,
		version: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "antifraud_ruleset_version", Help: "Version of the ruleset this replica evaluates.",
		}),
		reloads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "antifraud_ruleset_reloads_total", Help: "Ruleset reloads by result.",
		}, []string{"result"}),
	}
	reg.MustRegister(r.version, r.reloads)
	return r
}

func (r *Rules) Current() *Ruleset { return r.current.Load() }

// Load reads the ruleset now; the service does not start without one.
func (r *Rules) Load(ctx context.Context) error {
	rs, err := r.store.LoadRuleset(ctx)
	if err != nil {
		r.reloads.WithLabelValues("failed").Inc()
		return err
	}
	if r.mirror != nil {
		if err := r.mirror.SyncBlocked(ctx, rs.Blocked); err != nil {
			r.reloads.WithLabelValues("failed").Inc()
			return err
		}
	}
	r.current.Store(rs)
	r.version.Set(float64(rs.Version))
	r.reloads.WithLabelValues("loaded").Inc()
	return nil
}

func (r *Rules) Run(ctx context.Context) error {
	t := time.NewTicker(r.poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
		v, err := r.store.RulesetVersion(ctx)
		if err != nil {
			r.log.WarnContext(ctx, "ruleset version", slog.Any("error", err))
			continue
		}
		if cur := r.Current(); cur != nil && cur.Version == v {
			continue
		}
		if err := r.Load(ctx); err != nil {
			r.log.WarnContext(ctx, "ruleset reload failed; keeping the current one", slog.Any("error", err))
		}
	}
}

const ruleColumns = `rule_id, version, kind, params, action, weight, applies_to, mode, note, created_at, activated_at, retired_at`

func scanRule(row pgx.Row) (Rule, error) {
	var r Rule
	err := row.Scan(&r.RuleID, &r.Version, &r.Kind, &r.Params, &r.Action, &r.Weight, &r.AppliesTo, &r.Mode, &r.Note,
		&r.CreatedAt, &r.ActivatedAt, &r.RetiredAt)
	r.CreatedAt = r.CreatedAt.UTC()
	return r, err
}

func (s *Store) RulesetVersion(ctx context.Context) (int64, error) {
	var v int64
	if err := s.pool.QueryRow(ctx, `SELECT version FROM ruleset`).Scan(&v); err != nil {
		return 0, fmt.Errorf("ruleset version: %w", err)
	}
	return v, nil
}

// LoadRuleset reads the version, the rules in use, the scoring and the blocklist in one snapshot,
// so the version names exactly what was read.
func (s *Store) LoadRuleset(ctx context.Context) (*Ruleset, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("load ruleset: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var version int64
	if err = tx.QueryRow(ctx, `SELECT version FROM ruleset`).Scan(&version); err != nil {
		return nil, fmt.Errorf("ruleset version: %w", err)
	}
	rows, err := tx.Query(ctx, `SELECT `+ruleColumns+` FROM rules WHERE mode IN ('active', 'shadow') ORDER BY rule_id, version`)
	if err != nil {
		return nil, fmt.Errorf("load rules: %w", err)
	}
	rules, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Rule, error) { return scanRule(row) })
	if err != nil {
		return nil, fmt.Errorf("load rules: %w", err)
	}
	sc, err := currentScoring(ctx, tx)
	if err != nil {
		return nil, err
	}
	rows, err = tx.Query(ctx, `SELECT kind, value, reason, created_at FROM blocklist`)
	if err != nil {
		return nil, fmt.Errorf("load blocklist: %w", err)
	}
	blocked, err := pgx.CollectRows(rows, pgx.RowToStructByPos[BlocklistEntry])
	if err != nil {
		return nil, fmt.Errorf("load blocklist: %w", err)
	}
	return newRuleset(version, rules, sc, blocked)
}

func currentScoring(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (Scoring, error) {
	var sc Scoring
	err := q.QueryRow(ctx, `SELECT version, challenge_at, decline_at, note, created_at FROM scoring ORDER BY version DESC LIMIT 1`).
		Scan(&sc.Version, &sc.ChallengeAt, &sc.DeclineAt, &sc.Note, &sc.CreatedAt)
	if err != nil {
		return Scoring{}, fmt.Errorf("scoring: %w", err)
	}
	sc.CreatedAt = sc.CreatedAt.UTC()
	return sc, nil
}

var (
	ErrRuleNotFound = errors.New("rule version not found")
	ErrRuleMode     = errors.New("rule version is not in the mode this needs")
	ErrShadowVolume = errors.New("shadow version has not seen enough checks")
)

type RuleVersion struct {
	Rule
	// ChecksSeen is how many checks ran while this version was in use (shadow or active).
	ChecksSeen int64 `json:"checks_seen"`
	Hits       int64 `json:"hits"`
}

func (s *Store) ListRules(ctx context.Context) ([]RuleVersion, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+ruleColumns+`,
		       (SELECT count(*) FROM decisions d WHERE d.created_at >= r.created_at
		          AND (r.retired_at IS NULL OR d.created_at < r.retired_at)),
		       (SELECT count(*) FROM rule_hits h WHERE h.rule_id = r.rule_id AND h.version = r.version)
		FROM rules r ORDER BY rule_id, version DESC`)
	if err != nil {
		return nil, fmt.Errorf("list rules: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (RuleVersion, error) {
		var v RuleVersion
		err := row.Scan(&v.RuleID, &v.Version, &v.Kind, &v.Params, &v.Action, &v.Weight, &v.AppliesTo, &v.Mode, &v.Note,
			&v.CreatedAt, &v.ActivatedAt, &v.RetiredAt, &v.ChecksSeen, &v.Hits)
		v.CreatedAt = v.CreatedAt.UTC()
		return v, err
	})
}

// CreateVersion stores a new version of a rule, or the first one of a new rule, in shadow. A
// shadow version the rule already has is retired: one candidate at a time.
func (s *Store) CreateVersion(ctx context.Context, r Rule) (Rule, error) {
	r.Mode = ModeShadow
	var out Rule
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('rule:' || $1, 0))`, r.RuleID); err != nil {
			return fmt.Errorf("lock rule: %w", err)
		}
		if err := tx.QueryRow(ctx, `SELECT coalesce(max(version), 0) + 1 FROM rules WHERE rule_id = $1`, r.RuleID).Scan(&r.Version); err != nil {
			return fmt.Errorf("next version: %w", err)
		}
		if err := Validate(r); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE rules SET mode = 'retired', retired_at = now() WHERE rule_id = $1 AND mode = 'shadow'`, r.RuleID); err != nil {
			return fmt.Errorf("retire old shadow: %w", err)
		}
		var err error
		out, err = scanRule(tx.QueryRow(ctx, `
			INSERT INTO rules (rule_id, version, kind, params, action, weight, applies_to, mode, note)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING `+ruleColumns,
			r.RuleID, r.Version, r.Kind, r.Params, r.Action, r.Weight, r.AppliesTo, r.Mode, r.Note))
		if err != nil {
			return fmt.Errorf("insert rule: %w", err)
		}
		return nil
	})
	return out, err
}

// Activate puts a shadow version in use, after it has seen minChecks checks, and retires the
// version it replaces, in one transaction.
func (s *Store) Activate(ctx context.Context, ruleID string, version int, minChecks int64) (Rule, error) {
	var out Rule
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		cur, err := scanRule(tx.QueryRow(ctx, `SELECT `+ruleColumns+` FROM rules WHERE rule_id = $1 AND version = $2 FOR UPDATE`, ruleID, version))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRuleNotFound
		}
		if err != nil {
			return fmt.Errorf("load rule: %w", err)
		}
		if cur.Mode != ModeShadow {
			return fmt.Errorf("%w: %s v%d is %s, want shadow", ErrRuleMode, ruleID, version, cur.Mode)
		}
		var seen int64
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM decisions WHERE created_at >= $1`, cur.CreatedAt).Scan(&seen); err != nil {
			return fmt.Errorf("checks seen: %w", err)
		}
		if seen < minChecks {
			return fmt.Errorf("%w: %d of %d", ErrShadowVolume, seen, minChecks)
		}
		if _, err = tx.Exec(ctx, `UPDATE rules SET mode = 'retired', retired_at = now() WHERE rule_id = $1 AND mode = 'active'`, ruleID); err != nil {
			return fmt.Errorf("retire active: %w", err)
		}
		out, err = scanRule(tx.QueryRow(ctx, `
			UPDATE rules SET mode = 'active', activated_at = now() WHERE rule_id = $1 AND version = $2 RETURNING `+ruleColumns,
			ruleID, version))
		if err != nil {
			return fmt.Errorf("activate: %w", err)
		}
		return nil
	})
	return out, err
}

func (s *Store) Retire(ctx context.Context, ruleID string, version int) (Rule, error) {
	out, err := scanRule(s.pool.QueryRow(ctx, `
		UPDATE rules SET mode = 'retired', retired_at = now()
		WHERE rule_id = $1 AND version = $2 AND mode IN ('active', 'shadow') RETURNING `+ruleColumns, ruleID, version))
	if errors.Is(err, pgx.ErrNoRows) {
		var exists bool
		if qerr := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM rules WHERE rule_id = $1 AND version = $2)`, ruleID, version).Scan(&exists); qerr != nil {
			return Rule{}, fmt.Errorf("retire: %w", qerr)
		}
		if exists {
			return Rule{}, fmt.Errorf("%w: %s v%d is already retired", ErrRuleMode, ruleID, version)
		}
		return Rule{}, ErrRuleNotFound
	}
	if err != nil {
		return Rule{}, fmt.Errorf("retire: %w", err)
	}
	return out, nil
}

func (s *Store) Scoring(ctx context.Context) (Scoring, error) { return currentScoring(ctx, s.pool) }

func (s *Store) SetScoring(ctx context.Context, sc Scoring) (Scoring, error) {
	if err := sc.Validate(); err != nil {
		return Scoring{}, err
	}
	var out Scoring
	err := s.pool.QueryRow(ctx, `
		INSERT INTO scoring (challenge_at, decline_at, note) VALUES ($1, $2, $3)
		RETURNING version, challenge_at, decline_at, note, created_at`, sc.ChallengeAt, sc.DeclineAt, sc.Note).
		Scan(&out.Version, &out.ChallengeAt, &out.DeclineAt, &out.Note, &out.CreatedAt)
	if err != nil {
		return Scoring{}, fmt.Errorf("set scoring: %w", err)
	}
	out.CreatedAt = out.CreatedAt.UTC()
	return out, nil
}
