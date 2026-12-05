// Package risk is payments' gRPC client for antifraud.
package risk

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver/dns"

	antifraudv1 "github.com/Gandalff2k/PayFlow/internal/gen/antifraud/v1"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
)

type Client struct {
	conn *grpc.ClientConn
	api  antifraudv1.AntifraudServiceClient
}

// reconnectBackoff caps the wait between reconnects at a second. gRPC's default grows to 120 s,
// and calls fail at once while no connection is up, so after an antifraud outage every payment
// would keep getting the fail policy for that long although antifraud was back.
var reconnectBackoff = backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second}

// Dial connects lazily. With a dns:/// target every resolved replica gets a connection and calls
// are spread round robin; gRPC otherwise pins all calls to the first backend it reached.
func Dial(target string) (*Client, error) {
	// The resolver looks antifraud up again only when a connection fails, and by default not
	// sooner than 30 s after the last lookup. Behind a headless Service the lookup after an outage
	// finds no pods, so payments would keep the fail policy for up to 30 s after antifraud is back.
	dns.SetMinResolutionInterval(time.Second)
	conn, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin": {}}]}`),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: reconnectBackoff, MinConnectTimeout: time.Second}),
	)
	if err != nil {
		return nil, fmt.Errorf("antifraud client %s: %w", target, err)
	}
	return &Client{conn: conn, api: antifraudv1.NewAntifraudServiceClient(conn)}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) Check(ctx context.Context, req app.RiskRequest) (domain.Risk, error) {
	initiator := antifraudv1.Initiator_INITIATOR_CUSTOMER
	if req.Initiator == domain.InitiatorMerchant {
		initiator = antifraudv1.Initiator_INITIATOR_MERCHANT
	}
	resp, err := c.api.Check(ctx, &antifraudv1.CheckRequest{
		PaymentId:       req.PaymentID.String(),
		MerchantId:      req.MerchantID,
		Amount:          &antifraudv1.Money{Minor: req.Amount.Minor, Currency: req.Amount.Currency.Code()},
		CardToken:       req.CardToken,
		CardFingerprint: req.CardFingerprint,
		Initiator:       initiator,
		Customer: &antifraudv1.Customer{
			Email: req.Customer.Email, Ip: req.Customer.IP, DeviceId: req.Customer.DeviceID,
		},
	})
	if err != nil {
		return domain.Risk{}, fmt.Errorf("antifraud check: %w", err)
	}
	risk := domain.Risk{Score: int(resp.GetScore()), RulesetVersion: resp.GetRulesetVersion()}
	for _, h := range resp.GetHits() {
		risk.Hits = append(risk.Hits, domain.RuleHit{Rule: h.GetRuleId(), Version: int(h.GetVersion())})
	}
	switch resp.GetDecision() {
	case antifraudv1.Decision_DECISION_APPROVE:
		risk.Decision = domain.RiskApprove
		return risk, nil
	case antifraudv1.Decision_DECISION_DECLINE:
		risk.Decision = domain.RiskDecline
		return risk, nil
	case antifraudv1.Decision_DECISION_CHALLENGE:
		risk.Decision = domain.RiskChallenge
		return risk, nil
	default:
		// REVIEW is reserved for manual review, which payments does not handle; it is treated
		// like no answer, so the merchant's fail policy decides.
		return domain.Risk{}, fmt.Errorf("antifraud decision %s not supported yet", resp.GetDecision())
	}
}
