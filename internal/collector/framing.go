// Package collector collects bounded task logs independently of the scheduler.
package collector

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"time"
)

const (
	rawLimit    = 16 << 20
	lineLimit   = 100_000
	maxLine     = 64 << 10
	chunkSize   = 4096
	frameHeader = 8
)

var (
	errRawLimit    = errors.New("raw_byte_limit")
	errLineLimit   = errors.New("line_limit")
	errFrame       = errors.New("docker_frame_corrupt")
	errStream      = errors.New("docker_stream_interrupted")
	errWorker      = errors.New("docker_worker_stream_error")
	errLogsMissing = errors.New("task_logs_missing")
)

const (
	stdout = 1
	stderr = 2
	system = 3
)

const workerErrorPrefix = "Error grabbing logs: "

type streamLine struct {
	raw       []byte
	stream    string
	text      []byte
	timestamp time.Time
}

type streamReader struct {
	lineCount int
	maxLines  int
	onLine    func(streamLine) error
	longLine  bool
}

type carry struct {
	name  string
	bytes []byte
	drop  bool
}

func readStream(
	reader io.Reader, tty bool, bytesLimit int64, linesLimit int, onLine func(streamLine) error,
) (bool, error) {
	input := &budgetReader{input: reader, remaining: bytesLimit}
	state := streamReader{maxLines: linesLimit, onLine: onLine}
	streams := []carry{{name: "stdout"}, {name: "stderr"}}
	var err error
	if tty {
		streams = []carry{{name: "tty"}}
		err = state.consumeTTY(input, &streams[0])
	} else {
		err = state.consumeFrames(input, streams)
	}
	if err == nil {
		for _, stream := range streams {
			if len(stream.bytes) != 0 && !stream.drop {
				if err = state.emit(stream.name, stream.bytes); err != nil {
					break
				}
			}
		}
	}
	return state.longLine, err
}

type budgetReader struct {
	input     io.Reader
	remaining int64
}

func (r *budgetReader) Read(buffer []byte) (int, error) {
	if r.remaining == 0 {
		var peek [1]byte
		if _, err := io.ReadFull(r.input, peek[:]); err != nil {
			return 0, err
		}
		return 0, errRawLimit
	}
	n, err := r.input.Read(buffer[:min(int64(len(buffer)), r.remaining)])
	r.remaining -= int64(n)
	return n, err
}

func (s *streamReader) consumeTTY(reader io.Reader, stream *carry) error {
	var buffer [chunkSize]byte
	for {
		n, err := reader.Read(buffer[:])
		if consumeErr := s.consume(stream, buffer[:n]); consumeErr != nil {
			return consumeErr
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return streamError(err)
		}
	}
}

func (s *streamReader) consumeFrames(reader io.Reader, streams []carry) error {
	var header [frameHeader]byte
	var buffer [chunkSize]byte
	for {
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return frameError(err)
		}
		index, err := frameStream(header)
		if err != nil {
			return err
		}
		size := binary.BigEndian.Uint32(header[4:])
		if index == system {
			return readWorkerError(reader, buffer[:], size)
		}
		for remaining := size; remaining > 0; {
			n, readErr := io.ReadFull(reader, buffer[:min(remaining, chunkSize)])
			if consumeErr := s.consume(&streams[index], buffer[:n]); consumeErr != nil {
				return consumeErr
			}
			if readErr != nil {
				return frameError(readErr)
			}
			remaining -= uint32(n) // #nosec G115 -- n is bounded by the fixed chunk size.
		}
	}
}

func frameStream(header [frameHeader]byte) (int, error) {
	if header[1] != 0 || header[2] != 0 || header[3] != 0 {
		return 0, errFrame
	}
	switch header[0] {
	case stdout, stderr:
		return int(header[0]) - stdout, nil
	case system: // Docker uses this stream for worker-side log errors.
		return system, nil
	default:
		return 0, errFrame
	}
}

func readWorkerError(reader io.Reader, buffer []byte, size uint32) error {
	length := min(int64(size), int64(len(buffer)))
	if _, err := io.ReadFull(reader, buffer[:length]); err != nil {
		return frameError(err)
	}
	diagnostic := workerDiagnostic(buffer[:length])
	remaining := int64(size) - length
	if read, err := io.CopyN(io.Discard, reader, remaining); err != nil && read != remaining {
		return frameError(err)
	}
	return diagnostic
}

func workerDiagnostic(message []byte) error {
	message = bytes.ToLower(message)
	for _, marker := range []string{
		"no such container", "no such task", "container not found",
		"logging driver does not support reading", "logs have been purged",
	} {
		if bytes.Contains(message, []byte(marker)) {
			return errLogsMissing
		}
	}
	return errWorker
}

func frameError(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errFrame
	}
	return streamError(err)
}

func streamError(err error) error {
	if errors.Is(err, errRawLimit) {
		return errRawLimit
	}
	return errStream
}

func (s *streamReader) consume(stream *carry, input []byte) error {
	for len(input) > 0 {
		part, rest, complete := bytes.Cut(input, []byte{'\n'})
		if !stream.drop {
			if len(stream.bytes)+len(part) > maxLine {
				stream.bytes = stream.bytes[:0]
				stream.drop, s.longLine = true, true
			} else {
				stream.bytes = append(stream.bytes, part...)
			}
		}
		if complete {
			if err := s.finishLine(stream); err != nil {
				return err
			}
		}
		input = rest
	}
	return nil
}

func (s *streamReader) finishLine(stream *carry) error {
	if stream.drop {
		s.lineCount++
		if s.lineCount > s.maxLines {
			return errLineLimit
		}
	} else if err := s.emit(stream.name, stream.bytes); err != nil {
		return err
	}
	stream.bytes = stream.bytes[:0]
	stream.drop = false
	return nil
}

func (s *streamReader) emit(name string, line []byte) error {
	s.lineCount++
	if s.lineCount > s.maxLines {
		return errLineLimit
	}
	raw := line
	line = bytes.TrimSuffix(line, []byte{'\r'})
	prefix, rest, found := bytes.Cut(line, []byte{' '})
	if found {
		const maxTimestamp = 40
		if len(prefix) <= maxTimestamp {
			if at, err := time.Parse(time.RFC3339Nano, string(prefix)); err == nil {
				return s.onLine(streamLine{stream: name, raw: raw, text: rest, timestamp: at.UTC()})
			}
		}
	}
	if name == "tty" && bytes.HasPrefix(line, []byte(workerErrorPrefix)) {
		return workerDiagnostic(line)
	}
	return s.onLine(streamLine{stream: name, raw: raw, text: line})
}
