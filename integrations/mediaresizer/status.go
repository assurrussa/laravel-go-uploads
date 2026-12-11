package mediaresizer

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"path"
	"strconv"
	"strings"

	"github.com/assurrussa/gouploads/host"
	"go.laravel.com/db"
)

const (
	JobPending = "pending"
	JobFailed  = "failed"
)

// FindReadyDerivative returns a previously committed derivative from a file
// the host has already authorized. It also works with processing disabled.
// It returns no key for ambiguous outputs or a reservation that is not ready.
func FindReadyDerivative(file host.File, original, mediaType, format string) string {
	if file.ID <= 0 || file.DeletedAt.Valid || file.BlockCause != nil || !file.IsUploadCompleted() ||
		host.GetFileType(file.FileType) != mediaType || !supportedPreset(mediaType, format) ||
		original == "." || !fs.ValidPath(original) {
		return ""
	}
	data := file.GetData()
	if data.Presets["main"].RelativePath != original {
		return ""
	}
	var ready string
	for presetName, preset := range data.Presets {
		name := presetName.String()
		if !strings.HasPrefix(name, "flint-resized-") || path.Base(name) != name ||
			!readyResizeArtifact(preset) || preset.PresetName != name ||
			preset.MimeType != artifactType(format) || preset.MediaType != mediaType ||
			preset.RelativePath != path.Join(path.Dir(original), name+"."+format) {
			continue
		}
		if ready != "" {
			return ""
		}
		ready = preset.RelativePath
	}
	return ready
}

// JobState returns the processing state for a host-authorized file ID using
// the existing Laravel writer and Outbox tables. It never returns job payloads.
func JobState(ctx context.Context, writer *db.DB, activeTable, failedTable string, fileID int64) (string, error) {
	if writer == nil || activeTable == "" || failedTable == "" || fileID <= 0 {
		return "", errors.New("invalid media processing status source")
	}
	ctx = db.Writer(ctx)
	identifier := strconv.FormatInt(fileID, 10)
	exists := func(table string) (bool, error) {
		names := []string{AdmissionJob, finalizedAdmissionJob, PollJob, notificationAdmission, reconcileJob}
		query := db.Table(table).On(writer).WhereIn("name", names)
		switch writer.Dialect() {
		case db.Postgres:
			// Outbox payloads are text and may contain invalid JSON even for
			// recognized media job names. PostgreSQL 15 and older have no
			// portable safe JSON cast. Narrow the stream before parsing in Go.
			// A matching JSON ID either contains the decimal digits literally
			// or escapes one or more digits as a Unicode sequence.
			query = query.WhereRaw("(strpos(payload, ?) > 0 OR strpos(payload, ?) > 0)", identifier, "\\u")
			for row, err := range query.Select("payload").Cursor[struct{ Payload string }](ctx) {
				if err != nil {
					return false, err
				}
				if payloadHasFileID(row.Payload, identifier) {
					return true, nil
				}
			}
			return false, nil
		case db.MySQL:
			query = query.WhereRaw(
				"JSON_UNQUOTE(JSON_EXTRACT(CASE WHEN JSON_VALID(payload) THEN payload ELSE '{}' END, '$.fileId')) = ?",
				identifier,
			)
		default:
			query = query.WhereRaw(
				"CAST(json_extract(CASE WHEN json_valid(payload) THEN payload ELSE '{}' END, '$.fileId') AS TEXT) = ?",
				identifier,
			)
		}
		return query.Exists(ctx)
	}
	if active, err := exists(activeTable); err != nil {
		return "", err
	} else if active {
		return JobPending, nil
	}
	if failed, err := exists(failedTable); err != nil {
		return "", err
	} else if failed {
		return JobFailed, nil
	}
	return "", nil
}

// The real job uses a decimal JSON integer; retain compatibility with
// canonical string IDs as PostgreSQL's previous ->> lookup also matched them.
func payloadHasFileID(payload, id string) bool {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(payload), &fields); err != nil {
		return false
	}
	value := fields["fileId"]
	if string(value) == id {
		return true
	}
	var text string
	return len(value) != 0 && value[0] == '"' && json.Unmarshal(value, &text) == nil && text == id
}
