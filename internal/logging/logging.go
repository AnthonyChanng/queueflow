// Package logging builds the structured logger every QueueFlow command uses.
package logging

import (
	"fmt"
	"io"
	"log/slog"
)

// New returns a logger that writes one JSON object per line to w, at the named
// level and above: debug, info, warn, or error, in any letter case. An empty
// name means info.
//
// Times are written in UTC, like the times the API and the queueflow command
// print, so a log line and a stored attempt can be matched without converting.
func New(w io.Writer, level string) (*slog.Logger, error) {
	min := slog.LevelInfo
	if level != "" {
		if err := min.UnmarshalText([]byte(level)); err != nil {
			return nil, fmt.Errorf("log level %q: use debug, info, warn, or error", level)
		}
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: min,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey && a.Value.Kind() == slog.KindTime {
				a.Value = slog.TimeValue(a.Value.Time().UTC())
			}
			return a
		},
	})), nil
}
