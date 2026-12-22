package antifraud

import (
	"context"
	"log/slog"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	antifraudv1 "github.com/Gandalff2k/PayFlow/internal/gen/antifraud/v1"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type GRPCServer struct {
	antifraudv1.UnimplementedAntifraudServiceServer
	svc *Service
	log *slog.Logger
}

func NewGRPCServer(svc *Service, log *slog.Logger) *GRPCServer {
	return &GRPCServer{svc: svc, log: log}
}

func (g *GRPCServer) Check(ctx context.Context, in *antifraudv1.CheckRequest) (*antifraudv1.CheckResponse, error) {
	paymentID, err := uuid.Parse(in.GetPaymentId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "payment_id must be a uuid")
	}
	currency, err := money.ParseCurrency(in.GetAmount().GetCurrency())
	if err != nil || in.GetMerchantId() == "" || in.GetCardToken() == "" {
		return nil, status.Error(codes.InvalidArgument, "merchant_id, card_token and a known currency are required")
	}
	ctx = logging.WithCorrelationID(ctx, paymentID.String())
	c := in.GetCustomer()
	r, err := g.svc.Check(ctx, Request{
		PaymentID: paymentID, MerchantID: in.GetMerchantId(), Amount: money.New(in.GetAmount().GetMinor(), currency),
		CardToken: in.GetCardToken(), CardFingerprint: in.GetCardFingerprint(), Email: c.GetEmail(), IP: c.GetIp(), DeviceID: c.GetDeviceId(),
		MerchantInitiated: in.GetInitiator() == antifraudv1.Initiator_INITIATOR_MERCHANT,
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		g.log.ErrorContext(ctx, "check failed", slog.Any("error", err))
		return nil, status.Error(codes.Unavailable, "check failed")
	}
	decision := antifraudv1.Decision_DECISION_APPROVE
	switch r.Decision {
	case Decline:
		decision = antifraudv1.Decision_DECISION_DECLINE
	case Challenge:
		decision = antifraudv1.Decision_DECISION_CHALLENGE
	}
	resp := &antifraudv1.CheckResponse{Decision: decision, Rules: r.Rules, Score: int32(r.Score), RulesetVersion: r.RulesetVersion} //nolint:gosec // 0..100
	for _, h := range r.Hits {
		if h.Mode == ModeActive {
			resp.Hits = append(resp.Hits, &antifraudv1.RuleHit{RuleId: h.RuleID, Version: int32(h.Version)}) //nolint:gosec // versions are small
		}
	}
	return resp, nil
}
