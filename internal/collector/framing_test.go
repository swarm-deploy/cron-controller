package collector

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func frame(stream byte, payload string) []byte {
	header := make([]byte, frameHeader)
	header[0] = stream
	binary.BigEndian.PutUint32(header[4:], uint32(len(payload)))
	return append(header, payload...)
}

func TestMultiplexedFramesKeepSeparateLineCarry(t *testing.T) {
	joined := bytes.Join([][]byte{
		frame(1, "2026-01-02T03:04:05.001Z key=sta"), frame(2, "err=start"), frame(1, "rt\nnext=2"),
		frame(2, "end\n"), frame(1, "00"),
	}, nil)
	var values []LogLine
	long, err := readStream(bytes.NewReader(joined), false, rawLimit, lineLimit, func(line streamLine) error {
		values = append(values, LogLine{Timestamp: line.timestamp, Stream: line.stream, Text: string(line.text)})
		return nil
	})
	require.NoError(t, err)
	assert.False(t, long)
	assert.Equal(t, []LogLine{
		{Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 1_000_000, time.UTC), Stream: "stdout", Text: "key=start"},
		{Stream: "stderr", Text: "err=startend"}, {Stream: "stdout", Text: "next=200"},
	}, values)
}

func TestTruncatedOrCorruptFrames(t *testing.T) {
	huge := frame(1, "incomplete")
	binary.BigEndian.PutUint32(huge[4:], math.MaxUint32)
	corrupt := frame(1, "ok\n")
	corrupt[3] = 1
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"truncated header", []byte{1, 0, 0}},
		{"truncated frame", huge},
		{"reserved bytes", corrupt},
		{"unknown stream", frame(4, "incomplete")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var lines []string
			input := append(frame(1, "first\n"), tc.data...)
			_, err := readStream(bytes.NewReader(input), false, rawLimit, lineLimit, func(line streamLine) error {
				lines = append(lines, string(line.text))
				return nil
			})
			assert.ErrorIs(t, err, errFrame)
			assert.Equal(t, []string{"first"}, lines)
		})
	}
}

func TestLongLineSkipsOnlyThatStream(t *testing.T) {
	input := bytes.Join([][]byte{
		frame(1, strings.Repeat("x", maxLine)), frame(2, "healthy\n"),
		frame(1, "x\nnext\n"), frame(1, "final"),
	}, nil)
	var lines []string
	long, err := readStream(bytes.NewReader(input), false, rawLimit, lineLimit, func(line streamLine) error {
		lines = append(lines, line.stream+":"+string(line.text))
		return nil
	})
	require.NoError(t, err)
	assert.True(t, long)
	assert.Equal(t, []string{"stderr:healthy", "stdout:next", "stdout:final"}, lines)
}

func TestTTYAndAttemptBudgets(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		bytes       int64
		want        int
		err         error
	}{
		{"unterminated final line", "plain\nfinal", rawLimit, 2, nil},
		{"raw input over limit", strings.Repeat("a", rawLimit+1), rawLimit, 0, errRawLimit},
		{"line count over limit", strings.Repeat("a\n", lineLimit+1), rawLimit, lineLimit, errLineLimit},
		{"exact byte budget", "a\nb", 3, 2, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			count := 0
			_, err := readStream(strings.NewReader(tc.input), true, tc.bytes, lineLimit, func(line streamLine) error {
				if line.stream != "tty" {
					t.Fatalf("unexpected stream %s", line.stream)
				}
				count++
				return nil
			})
			assert.ErrorIs(t, err, tc.err)
			assert.Equal(t, tc.want, count)
		})
	}
	_, err := readStream(bytes.NewReader(frame(1, "a\n")), false, frameHeader, lineLimit, func(streamLine) error {
		t.Fatal("a frame's byte budget must include its header")
		return nil
	})
	assert.ErrorIs(t, err, errRawLimit)
}

func TestWorkerErrorRecordsOnlySafeReasons(t *testing.T) {
	for _, tc := range []struct {
		name string
		body []byte
		tty  bool
		want error
	}{
		{"tty daemon failure", []byte("Error grabbing logs: node unavailable\n"), true, errWorker},
		{"mux missing container", frame(3, "Error grabbing logs: No such container: hidden\n"), false, errLogsMissing},
		{"truncated system frame", frame(3, "worker failure")[:frameHeader+2], false, errFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := readStream(bytes.NewReader(tc.body), tc.tty, rawLimit, lineLimit, func(streamLine) error {
				t.Fatal("a worker error must not be emitted as application text")
				return nil
			})
			assert.ErrorIs(t, err, tc.want)
		})
	}
}
