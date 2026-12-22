package db

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
)

// queryTracer makes pool acquires, queries and batches spans, but only inside a trace that already
// exists. The relay, the scheduler and the sweeps poll Postgres many times a second; as roots
// those polls would be most of the traces and hide the requests.
type queryTracer struct{}

type spanKey struct{}

func (queryTracer) start(ctx context.Context, name string, attrs ...attribute.KeyValue) context.Context {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		// Marks "no span of ours", so the end hook does not end the caller's span.
		return context.WithValue(ctx, spanKey{}, nil)
	}
	ctx, span := tracing.Tracer().Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(append(attrs, attribute.String("db.system.name", "postgresql"))...))
	return context.WithValue(ctx, spanKey{}, span)
}

func (queryTracer) end(ctx context.Context, err error, attrs ...attribute.KeyValue) {
	span, ok := ctx.Value(spanKey{}).(trace.Span)
	if !ok {
		return
	}
	span.SetAttributes(attrs...)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

func (t queryTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return t.start(ctx, "pg "+verb(data.SQL),
		attribute.String("db.namespace", conn.Config().Database),
		// The text only: arguments may carry customer data.
		attribute.String("db.query.text", compact(data.SQL)))
}

func (t queryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	t.end(ctx, data.Err, attribute.Int64("db.response.rows", data.CommandTag.RowsAffected()))
}

func (t queryTracer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	return t.start(ctx, "pg batch",
		attribute.String("db.namespace", conn.Config().Database),
		attribute.Int("db.operation.batch.size", data.Batch.Len()))
}

func (queryTracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	trace.SpanFromContext(ctx).AddEvent("query", trace.WithAttributes(attribute.String("db.query.text", compact(data.SQL))))
}

func (t queryTracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchEndData) {
	t.end(ctx, data.Err)
}

// The wait for a pooled connection: under load (and behind PgBouncer) this is where a request
// queues before Postgres sees it.
func (t queryTracer) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return t.start(ctx, "pg pool acquire")
}

func (t queryTracer) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	t.end(ctx, data.Err)
}

func verb(sql string) string {
	f := strings.Fields(sql)
	if len(f) == 0 {
		return "query"
	}
	return strings.ToUpper(f[0])
}

func compact(sql string) string {
	s := strings.Join(strings.Fields(sql), " ")
	if len(s) > 500 {
		s = s[:500] + "…"
	}
	return s
}
