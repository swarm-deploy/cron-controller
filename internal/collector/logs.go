package collector

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const (
	logMaxLines = 200
	logMaxBytes = 256 << 10
)

// LogLine is one safe, decoded line of an on-demand task log response.
type LogLine struct {
	// Timestamp is the Docker timestamp when present.
	Timestamp time.Time
	// Stream identifies stdout, stderr, or TTY.
	Stream string
	// Text is the line with control characters escaped.
	Text string
}

// Logs reports on-demand log availability and bounded output.
type Logs struct {
	// Availability describes whether Docker can provide the task logs.
	Availability string
	// Reason is a redacted diagnostic.
	Reason string
	// Truncated indicates that some log output was omitted.
	Truncated bool
	// Lines contains the available decoded text.
	Lines []LogLine
}

// TaskLogs verifies task ownership and reads a bounded tail independently of collection.
func (c *Collector) TaskLogs(ctx context.Context, runID, taskID string, tail int) (Logs, error) {
	task, err := c.store.Task(ctx, runID, taskID)
	if err != nil {
		return Logs{}, err
	}
	if task.CollectionStatus == domain.CollectionNotStarted {
		return Logs{Availability: "not_started", Reason: "container_not_started"}, nil
	}
	if tail == 0 {
		tail = logMaxLines
	}
	return c.readTail(ctx, task, max(1, min(logMaxLines, tail))), nil
}

func (c *Collector) readTail(ctx context.Context, task domain.RunTask, tail int) Logs {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	tty, err := c.taskTTY(ctx, task)
	if err != nil {
		return Logs{Availability: "unavailable", Reason: dockerFailure(err).reason}
	}
	reader, err := c.docker.TaskLogs(ctx, task.ID, logOptions(strconv.Itoa(tail)))
	if err != nil {
		return Logs{Availability: "unavailable", Reason: dockerFailure(err).reason}
	}
	defer func() { _ = reader.Close() }()
	result := Logs{Availability: "available"}
	total := 0
	long, err := readStream(reader, tty, logMaxBytes, tail, func(line streamLine) error {
		text := safeLogText(artifacts.RedactLog(string(line.text)))
		total += len(text)
		if total > logMaxBytes {
			return errRawLimit
		}
		result.Lines = append(result.Lines, LogLine{Timestamp: line.timestamp, Stream: line.stream, Text: text})
		return nil
	})
	result.Truncated = long || err != nil
	switch {
	case err != nil:
		result.Reason = err.Error()
		if len(result.Lines) == 0 && !errors.Is(err, errRawLimit) && !errors.Is(err, errLineLimit) {
			result.Availability = "unavailable"
		}
	case long:
		result.Reason = "line_byte_limit"
	case len(result.Lines) == 0:
		result.Availability, result.Reason = "unavailable", "task_logs_empty_or_purged"
	}
	return result
}

func safeLogText(value string) string {
	var result strings.Builder
	for _, char := range value {
		if unicode.IsPrint(char) {
			result.WriteRune(char)
		} else {
			quoted := strconv.QuoteRuneToASCII(char)
			result.WriteString(quoted[1 : len(quoted)-1])
		}
	}
	return result.String()
}
