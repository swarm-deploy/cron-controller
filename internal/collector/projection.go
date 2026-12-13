package collector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/storage"
)

const (
	maxArtifacts  = 1000
	maxFields     = 16
	maxProjection = 8 << 10
	batchSize     = 128
)

var (
	errQuota      = errors.New("artifact_limit")
	errProjection = errors.New("artifact_projection_limit")
	errSave       = errors.New("artifact_storage_failed")
)

type ordinalKey struct {
	stream    string
	timestamp string
	rawHash   [sha256.Size]byte
}

type projector struct {
	store      *storage.Store
	task       domain.RunTask
	rules      artifacts.Rules
	ordinals   map[ordinalKey]int
	batch      []domain.Projection
	diagnostic string
	limit      string
	lines      int
}

func newProjector(store *storage.Store, task domain.RunTask, rules artifacts.Rules) *projector {
	return &projector{store: store, task: task, rules: rules, ordinals: map[ordinalKey]int{}}
}

func (p *projector) project(ctx context.Context, line streamLine) error {
	p.lines++
	fields, diagnostic := p.rules.Project(line.text)
	if diagnostic != "" && (p.diagnostic == "" || diagnostic == "sensitive_projection") {
		p.diagnostic = diagnostic
	}
	if fields == nil {
		return nil
	}
	if len(fields) > maxFields {
		p.limit = "artifact_field_limit"
		return nil
	}
	key := ordinalKey{stream: line.stream, rawHash: sha256.Sum256(line.raw)}
	if !line.timestamp.IsZero() {
		key.timestamp = line.timestamp.Format(timestampLayout)
	}
	p.ordinals[key]++
	projection, err := p.makeProjection(line, key, fields)
	if errors.Is(err, errProjection) {
		p.limit = err.Error()
		return nil
	}
	if err != nil {
		return err
	}
	p.batch = append(p.batch, *projection)
	if len(p.batch) >= batchSize {
		return p.flush(ctx)
	}
	return nil
}

const timestampLayout = "2006-01-02T15:04:05.000000000Z"

func (p *projector) makeProjection(
	line streamLine, key ordinalKey, fields map[string]artifacts.Value,
) (*domain.Projection, error) {
	body, err := json.Marshal(fields)
	if err != nil {
		return nil, errSave
	}
	if len(body) > maxProjection {
		return nil, errProjection
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%s\x00%x\x00%s",
		p.task.ID, key.stream, key.timestamp, key.rawHash, strconv.Itoa(p.ordinals[key])))
	id := hex.EncodeToString(sum[:])
	at := domain.At(line.timestamp)
	if line.timestamp.IsZero() {
		at = p.task.CreatedAt
		if p.task.FinishedAt != nil {
			at = *p.task.FinishedAt
		}
	}
	result := &domain.Projection{Artifact: domain.Artifact{
		ID: id, RunID: p.task.RunID, TaskID: p.task.ID, ObservedAt: at, Stream: line.stream,
		DedupKey: id, FieldsJSON: string(body), SanitizedSource: string(body),
	}}
	for name, val := range fields {
		result.Fields = append(result.Fields, domain.ArtifactField{
			ArtifactID: id, RunID: p.task.RunID, Name: name, Type: string(val.Type), Value: val.Text,
		})
	}
	return result, nil
}

func (p *projector) flush(ctx context.Context) error {
	if len(p.batch) == 0 {
		return nil
	}
	batch := p.batch
	p.batch = nil
	full, err := p.store.SaveProjections(ctx, p.task.RunID, batch, maxArtifacts)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return errStream
		}
		return errSave
	}
	if full {
		return errQuota
	}
	return nil
}

func (p *projector) finish(ctx context.Context, readErr error, long bool) outcome {
	if err := p.flush(ctx); err != nil && (readErr == nil || ctx.Err() == nil) {
		readErr = err
	}
	switch {
	case errors.Is(readErr, errWorker), errors.Is(readErr, errStream):
		return outcome{status: domain.CollectionUnavailable, reason: readErr.Error(), retry: true}
	case errors.Is(readErr, errLogsMissing):
		return outcome{status: domain.CollectionUnavailable, reason: readErr.Error()}
	case readErr != nil:
		return outcome{status: domain.CollectionPartial, reason: readErr.Error()}
	case long:
		return outcome{status: domain.CollectionPartial, reason: "line_byte_limit"}
	case p.limit != "":
		return outcome{status: domain.CollectionPartial, reason: p.limit}
	case p.lines == 0:
		return outcome{status: domain.CollectionUnavailable, reason: "task_logs_empty_or_purged"}
	default:
		return outcome{status: domain.CollectionCollected, reason: p.diagnostic}
	}
}
