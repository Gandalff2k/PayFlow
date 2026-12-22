package logging

import (
	"fmt"
	"io"
	"log/slog"
)

// level: debug, info, warn or error.
func New(service, level string, w io.Writer) (*slog.Logger, error) {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("log level %q: %w", level, err)
	}
	h := correlationHandler{slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lvl})}
	return slog.New(h).With(slog.String("service", service)), nil
}
