package internal_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream/internal"
)

func TestInitLog_PrettyHandler(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "pretty", false)
	slog.Default().Info("test message")

	output := buf.String()
	if strings.Contains(output, "\x1b[") {
		t.Fatalf("expected no ANSI codes for non-TTY writer, got: %q", output)
	}
}

func TestInitLog_TextHandler(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "text", false)
	slog.Default().Info("test message")
}

func TestInitLog_JSONHandler(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "json", false)
	slog.Default().Info("test message")
}

func TestInitLog_JSONSeverity(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "TRACE", "json", false)
	logger := slog.Default().WithGroup("gs")
	logger.Log(context.Background(), internal.LevelTrace, "trace")
	logger.Debug("debug", "level", 3)
	logger.Info("info")
	logger.Warn("warn")
	logger.Error("error")

	want := []string{
		`"level":"TRACE","severity":"DEBUG"`,
		`"level":"DEBUG","severity":"DEBUG"`,
		`"level":"INFO","severity":"INFO"`,
		`"level":"WARN","severity":"WARNING"`,
		`"level":"ERROR","severity":"ERROR"`,
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != len(want) {
		t.Fatalf("expected %d lines, got %d: %s", len(want), len(lines), buf.String())
	}
	for i, line := range lines {
		if !strings.Contains(line, want[i]) {
			t.Errorf("line %d: expected %s, got: %s", i, want[i], line)
		}
	}
	// severity stays top-level even when the logger has a group open.
	if !strings.Contains(lines[1], `"gs":{"level":3}`) {
		t.Errorf("expected grouped attrs under gs, got: %s", lines[1])
	}
}

func TestInitLog_TextNoSeverity(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "text", false)
	slog.Default().Info("test message")
	if strings.Contains(buf.String(), "severity") {
		t.Fatalf("expected no severity in text output, got: %s", buf.String())
	}
}

func TestInitLog_AddSource(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "text", true)
	slog.Default().Info("test message")

	output := buf.String()
	if !strings.Contains(output, "source=") {
		t.Fatalf("expected source= in output, got: %s", output)
	}
}

func TestInitLog_PrettyAddSource(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "pretty", true)
	slog.Default().Info("test message")

	output := buf.String()
	if !strings.Contains(output, "log_test.go") {
		t.Fatalf("expected source file in output, got: %s", output)
	}
}

func TestInitLog_AllLevels(t *testing.T) {
	for _, level := range []string{"TRACE", "DEBUG", "INFO", "WARN", "WARNING", "ERROR"} {
		t.Run(level, func(t *testing.T) {
			var buf bytes.Buffer
			internal.InitLog(&buf, level, "text", false)
		})
	}
}

func TestReplaceAttr_TraceLevel(t *testing.T) {
	a := slog.Attr{Key: slog.LevelKey, Value: slog.AnyValue(internal.LevelTrace)}
	got := internal.ReplaceAttr(nil, a)
	if got.Value.String() != "TRACE" {
		t.Fatalf("expected TRACE, got %s", got.Value.String())
	}
}

func TestReplaceAttr_NonTraceLevelUnchanged(t *testing.T) {
	a := slog.Attr{Key: slog.LevelKey, Value: slog.AnyValue(slog.LevelInfo)}
	got := internal.ReplaceAttr(nil, a)
	if got.Value.Any() != slog.LevelInfo {
		t.Fatalf("expected INFO level unchanged, got %v", got.Value.Any())
	}
}

func TestReplaceAttr_SourceCleaning(t *testing.T) {
	src := &slog.Source{
		Function: "github.com/benbjohnson/litestream/db.(*DB).Replicate",
		File:     "github.com/benbjohnson/litestream/db.go",
		Line:     211,
	}
	a := slog.Attr{Key: slog.SourceKey, Value: slog.AnyValue(src)}
	got := internal.ReplaceAttr(nil, a)
	gotSrc := got.Value.Any().(*slog.Source)
	if gotSrc.File != "db.go" {
		t.Fatalf("expected db.go, got %s", gotSrc.File)
	}
}

func TestCleanSourcePath(t *testing.T) {
	tests := []struct {
		name string
		file string
		want string
	}{
		{
			name: "module prefix stripped",
			file: "github.com/benbjohnson/litestream/db.go",
			want: "db.go",
		},
		{
			name: "nested path",
			file: "github.com/benbjohnson/litestream/internal/internal.go",
			want: "internal/internal.go",
		},
		{
			name: "absolute with module path",
			file: "/Users/dev/go/pkg/mod/github.com/benbjohnson/litestream@v0.5.0/db.go",
			want: "db.go",
		},
		{
			name: "absolute checkout path",
			file: "/Users/dev/projects/litestream/db.go",
			want: "db.go",
		},
		{
			name: "absolute checkout nested path",
			file: "/workspace/litestream/internal/internal.go",
			want: "internal/internal.go",
		},
		{
			name: "no module prefix",
			file: "other/package/file.go",
			want: "other/package/file.go",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := &slog.Source{File: tt.file}
			internal.CleanSourcePath(src)
			if src.File != tt.want {
				t.Fatalf("got %s, want %s", src.File, tt.want)
			}
		})
	}
}
