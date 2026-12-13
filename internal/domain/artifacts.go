package domain

// Artifact is one sanitized projection of a Docker log line.
type Artifact struct {
	// ID is the stable artifact identifier.
	ID string `db:"artifact_id"`
	// RunID is the owning run.
	RunID string `db:"run_id"`
	// TaskID is the source task.
	TaskID string `db:"task_id"`
	// ObservedAt is the Docker timestamp, or the task observation time if absent.
	ObservedAt Timestamp `db:"observed_at_utc"`
	// Stream is the originating Docker stream.
	Stream string `db:"stream"`
	// DedupKey identifies the original line across collection attempts.
	DedupKey string `db:"dedup_key"`
	// FieldsJSON contains the typed, allowlisted values.
	FieldsJSON string `db:"fields_json"`
	// SanitizedSource is a rendering of only the projected fields.
	SanitizedSource string `db:"sanitized_source"`
}

// ArtifactField is an indexed, typed value from an artifact projection.
type ArtifactField struct {
	// ArtifactID identifies the projection.
	ArtifactID string `db:"artifact_id"`
	// RunID identifies the owning run.
	RunID string `db:"run_id"`
	// Name is the output field name.
	Name string `db:"field_name"`
	// Type is the original scalar type.
	Type string `db:"field_type"`
	// Value is the canonical text of that scalar.
	Value string `db:"field_value_text"`
}

// Projection groups an artifact with its field index entries for atomic insertion.
type Projection struct {
	// Artifact contains the safe source and typed values.
	Artifact Artifact
	// Fields contains the corresponding indexed fields.
	Fields []ArtifactField
}
