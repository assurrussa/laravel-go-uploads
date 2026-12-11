package mediaresizer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"

	"github.com/assurrussa/gouploads/host"
)

func (p *Pipeline) save(ctx context.Context, ticket ticket, artifact Artifact) error {
	maximumBytes := p.config.MaxArtifactBytes
	contentType := artifactType(ticket.OutputFormat)
	if ticket.IdempotencyKey == "" || ticket.Profile != artifact.Preset || contentType == "" {
		return errors.New("invalid media artifact configuration")
	}
	name, output := p.artifactKey(ticket.SourceKey, ticket.IdempotencyKey, ticket.Profile, ticket.OutputFormat)
	preset := host.PresetName(name)
	file, err := p.deps.Files.GetByID(ctx, ticket.FileID)
	if err != nil || file.ID != ticket.FileID {
		return err
	}
	if _, key, err := p.original(ctx, file); err != nil || key != ticket.SourceKey {
		return err // Deleted or replaced: never attach a stale result.
	}
	if committedDerivative(file.GetData().Presets[preset], name, output, contentType, ticket.MediaType) {
		return nil // A retry can succeed after the remote download expires.
	}
	input, err := p.deps.Client.Download(ctx, ticket.MediaType, artifact)
	if err != nil {
		return err
	}
	if input.Body == nil {
		return errors.New("media artifact response contains no stream")
	}
	defer func() { _ = input.Body.Close() }()
	if input.ContentLength > maximumBytes || artifact.Size > maximumBytes {
		return errors.New("media artifact exceeds the configured size")
	}
	// Read and verify outside the file transaction. The database row is
	// locked only when committing this bounded spool to Laravel Storage.
	temp, err := os.CreateTemp("", "mediaresizer-derivative-*")
	if err != nil {
		return err
	}
	defer func() { _ = temp.Close(); _ = os.Remove(temp.Name()) }()
	digest := sha256.New()
	size, err := io.Copy(io.MultiWriter(temp, digest), io.LimitReader(input.Body, maximumBytes+1))
	if err != nil {
		return err
	}
	if size <= 0 || size > maximumBytes || (input.ContentLength > 0 && size != input.ContentLength) ||
		(artifact.Size > 0 && size != artifact.Size) {
		return errors.New("invalid media artifact length")
	}
	var header [512]byte
	n, err := temp.ReadAt(header[:], 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if http.DetectContentType(header[:n]) != contentType {
		return errors.New("invalid media artifact type")
	}
	info := host.FilePreset{
		PresetName: name, RelativePath: output, Size: size, MimeType: contentType, MediaType: ticket.MediaType,
		ChecksumSHA256: hex.EncodeToString(digest.Sum(nil)),
	}
	needsWrite, err := p.reserveDerivative(ctx, ticket, info)
	if err != nil || !needsWrite {
		return err
	}
	return p.commitDerivative(ctx, ticket, info, temp)
}

func (p *Pipeline) reserveDerivative(ctx context.Context, ticket ticket, info host.FilePreset) (bool, error) {
	name, output := info.PresetName, info.RelativePath
	preset := host.PresetName(name)
	contentType := info.MimeType
	// Reserve the key before touching the disk. If the disk write succeeds
	// but the last SQL commit does not, the native deletion plan will still
	// find this object. A reservation is never exposed as a ready derivative.
	needsWrite := false
	err := p.deps.Transaction.RunInTx(ctx, func(ctx context.Context) error {
		needsWrite = false
		if owned, err := p.lockCommit(ctx, ticket); err != nil || !owned {
			return err
		}
		file, err := p.deps.Files.GetByIDForUpdate(ctx, ticket.FileID)
		if err != nil || file.ID != ticket.FileID {
			return err
		}
		if _, key, err := p.original(ctx, file); err != nil || key != ticket.SourceKey {
			return err
		}
		data := file.GetData()
		if existing, reserved := data.Presets[preset]; reserved {
			if existing.RelativePath != output {
				return errors.New("media artifact reservation mismatch")
			}
			if readyResizeArtifact(existing) {
				if !committedDerivative(existing, name, output, contentType, ticket.MediaType) {
					return errors.New("media artifact metadata mismatch")
				}
				return nil
			}
			needsWrite = true
			return nil
		}
		data.Presets[preset] = host.FilePreset{PresetName: name, RelativePath: output, MediaType: ticket.MediaType}
		file.SetData(data)
		needsWrite = true
		return p.deps.Files.Update(ctx, file.ID, file)
	})
	return needsWrite, err
}

func (p *Pipeline) commitDerivative(ctx context.Context, ticket ticket, info host.FilePreset, verified io.ReaderAt) error {
	name, output := info.PresetName, info.RelativePath
	preset := host.PresetName(name)
	contentType := info.MimeType
	var committed host.File
	err := p.deps.Transaction.RunInTx(ctx, func(ctx context.Context) error {
		committed = host.File{}
		if owned, err := p.lockCommit(ctx, ticket); err != nil || !owned {
			return err
		}
		file, err := p.deps.Files.GetByIDForUpdate(ctx, ticket.FileID)
		if err != nil || file.ID != ticket.FileID {
			return err
		}
		disk, key, err := p.original(ctx, file)
		if err != nil || key != ticket.SourceKey {
			return err
		}
		data := file.GetData()
		reservation := data.Presets[preset]
		if reservation.RelativePath != output {
			return errors.New("media artifact reservation mismatch")
		}
		if readyResizeArtifact(reservation) {
			if !committedDerivative(reservation, name, output, contentType, ticket.MediaType) {
				return errors.New("media artifact metadata mismatch")
			}
			return nil
		}
		// Hold the row lock across the bounded write so native deletion
		// cannot finish removing this key before the object is written.
		// The transaction runner may replay the callback after a rollback.
		if err := disk.WriteStream(ctx, output, io.NewSectionReader(verified, 0, info.Size)); err != nil {
			return err
		}
		data.Presets[preset] = info
		file.SetData(data)
		if err := p.deps.Files.Update(ctx, file.ID, file); err != nil {
			return err
		}
		result := p.readyVariants(file, ticket.SourceKey)
		if len(result.Variants) == 0 {
			return nil
		}
		if p.deps.BeforeReady != nil {
			if err := p.deps.BeforeReady(ctx, file, result); err != nil {
				return err
			}
		}
		committed = file
		return p.completeCommit(ctx, ticket)
	})
	if err == nil && committed.ID > 0 && p.deps.OnReady != nil {
		p.deps.OnReady(ctx, committed)
	}
	return err
}

func readyResizeArtifact(preset host.FilePreset) bool {
	return preset.RelativePath != "" && preset.Size > 0 && preset.ChecksumSHA256 != ""
}

func committedDerivative(preset host.FilePreset, name, key, mimeType, mediaType string) bool {
	return readyResizeArtifact(preset) && preset.PresetName == name && preset.RelativePath == key &&
		preset.MimeType == mimeType && preset.MediaType == mediaType
}

func artifactType(format string) string {
	switch format {
	case "mp4":
		return "video/mp4"
	case "png":
		return "image/png"
	default:
		return ""
	}
}

func derivativeKey(original, identity, format string) (name, key string) {
	hash := sha256.Sum256([]byte(identity))
	name = fmt.Sprintf("flint-resized-%x", hash[:16])
	return name, path.Join(path.Dir(original), name+"."+format)
}

// ReadyDerivative returns the verified derivative key for a file the caller
// has already authorized. The returned key is not an authorization grant.
func (p *Pipeline) ReadyDerivative(ctx context.Context, file host.File, original string) (string, error) {
	_, key, err := p.original(ctx, file)
	if err != nil || key == "" || key != original {
		return "", err
	}
	return p.readyDerivativeForKey(file, key), nil
}

func (p *Pipeline) readyDerivativeForKey(file host.File, key string) string {
	result := p.readyVariants(file, key)
	return result.Variants[result.Primary].RelativePath
}

func (p *Pipeline) artifactKey(original, identity, name, format string) (presetName, key string) {
	if p.tokenProfile() {
		identity += "\x00" + name
	}
	return derivativeKey(original, identity, format)
}

// A new attempt verifies every output and reuses its private object keys.
// Detachment hands released reservations to the host's cleanup worker.
func (p *Pipeline) resetArtifacts(ctx context.Context, operation mediaOperation, discard bool) error {
	file, err := p.deps.Files.GetByIDForUpdate(ctx, operation.FileID)
	if err != nil || file.ID != operation.FileID {
		return err
	}
	data := file.GetData()
	changed := false
	var released []string
	for _, spec := range p.config.outputs() {
		name, key := p.artifactKey(operation.SourceKey, operation.SourceIdentity, spec.Name, spec.Format)
		preset := host.PresetName(name)
		stored := data.Presets[preset]
		if stored.RelativePath != key {
			continue
		}
		if discard {
			released = append(released, key)
			delete(data.Presets, preset)
			changed = true
		} else if readyResizeArtifact(stored) {
			data.Presets[preset] = host.FilePreset{PresetName: name, RelativePath: key, MediaType: p.config.MediaType}
			changed = true
		}
	}
	if !changed {
		return nil
	}
	file.SetData(data)
	if err := p.deps.Files.Update(ctx, file.ID, file); err != nil {
		return err
	}
	if discard {
		return p.deps.BeforeDiscard(ctx, file, released)
	}
	return nil
}

// ReadyVariants reads a complete set of validated variants for a file the
// host has already authorized. sourceKey identifies the admitted original;
// it can still be used after the host promotes a variant to the main file.
func (p *Pipeline) ReadyVariants(_ context.Context, file host.File, sourceKey string) (ReadyResult, error) {
	if file.ID <= 0 || file.DeletedAt.Valid || file.BlockCause != nil || !file.IsUploadCompleted() ||
		host.GetFileType(file.FileType) != p.config.MediaType || sourceKey == "." || !fs.ValidPath(sourceKey) {
		return ReadyResult{}, nil
	}
	return p.readyVariants(file, sourceKey), nil
}

func (p *Pipeline) readyVariants(file host.File, key string) ReadyResult {
	outputs := p.config.outputs()
	if len(outputs) == 0 {
		return ReadyResult{}
	}
	identity := p.identity(file.ID, key)
	stored := file.GetData().Presets
	variants := make(map[string]host.FilePreset, len(outputs))
	for _, spec := range outputs {
		name, output := p.artifactKey(key, identity, spec.Name, spec.Format)
		preset := stored[host.PresetName(name)]
		if !committedDerivative(preset, name, output, artifactType(spec.Format), p.config.MediaType) {
			return ReadyResult{}
		}
		variants[spec.Name] = preset
	}
	return ReadyResult{SourceKey: key, Primary: p.config.primary(), Variants: variants}
}
