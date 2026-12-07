package gouploads

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"regexp"
	"strings"

	"github.com/assurrussa/gouploads/host"
	"go.laravel.com/storage"
)

// FinalDisk directs finished GoUploads originals to a configured Laravel disk.
// The GoUploads storage still owns staging and its lifecycle. This adapter is
// intended for an original-only runtime with a local TUS spool.
type FinalDisk struct {
	staging host.Storage
	disk    *storage.Disk
	prefix  string
}

var _ host.Storage = (*FinalDisk)(nil)

// Fixed points of GoUploads' final directory segment sanitizer: no whitespace,
// uppercase, repeated hyphens, leading/trailing hyphens, or other punctuation.
var finalPrefixSegment = regexp.MustCompile(`^[a-z0-9][a-z0-9_]*(-[a-z0-9_]+)*$`)

// NewFinalDisk binds a Laravel disk and the same final prefix as GoUploads.
// Use an explicit canonical prefix: the adapter does not rewrite it.
// It does not create clients, ask for public URLs, or manage TUS sessions.
// Pass a resolved disk or use a Laravel application context for named disks.
func NewFinalDisk(staging host.Storage, disk *storage.Disk, prefix string) (*FinalDisk, error) {
	if staging == nil || disk == nil {
		return nil, errors.New("gouploads: staging storage and final Laravel disk are required")
	}
	if !diskKey(prefix) || under(prefix, "tmp") {
		return nil, errors.New("gouploads: final prefix must be relative and outside temporary storage")
	}
	for segment := range strings.SplitSeq(prefix, "/") {
		if !finalPrefixSegment.MatchString(segment) {
			return nil, errors.New("gouploads: final prefix must use canonical lowercase GoUploads path segments")
		}
	}
	return &FinalDisk{staging: staging, disk: disk, prefix: prefix}, nil
}

func (s *FinalDisk) SavePersist(ctx context.Context, in host.SaveFileInput) (host.StoredFile, error) {
	if !diskKey(in.Dir) || !diskKey(in.FileName) || strings.Contains(in.FileName, "/") {
		return host.StoredFile{}, fs.ErrInvalid
	}
	if !under(in.Dir, s.prefix) {
		// In OriginalOnly, SavePersist writes a completed artifact, never
		// a staged chunk. Fail if the runtime and disk prefixes disagree.
		return host.StoredFile{}, fmt.Errorf("gouploads: final destination outside Laravel disk prefix: %w", fs.ErrInvalid)
	}
	if err := in.Validate(); err != nil {
		return host.StoredFile{}, err
	}
	key := path.Join(in.Dir, in.FileName)
	if err := s.disk.WriteStream(ctx, key, in.Reader); err != nil {
		return host.StoredFile{}, err
	}
	return host.StoredFile{RelativePath: key, Size: in.Size, MimeType: in.MimeType}, nil
}

func (s *FinalDisk) SaveTemp(ctx context.Context, in host.SaveFileInput) (host.StoredFile, error) {
	return s.staging.SaveTemp(ctx, in)
}

func (s *FinalDisk) Commit(ctx context.Context, in host.CommitInput) (host.StoredFile, error) {
	// Original finalization streams via SavePersist and queues cleanup in its
	// transaction. Do not introduce a move that deletes staging before commit.
	if !diskKey(in.Path) || !diskKey(in.DestDir) ||
		under(in.Path, s.prefix) || under(in.DestDir, s.prefix) {
		return host.StoredFile{}, fs.ErrInvalid
	}
	return s.staging.Commit(ctx, in)
}

func (s *FinalDisk) Exists(ctx context.Context, in host.ExistFileInput) (host.ExistFile, error) {
	if !diskKey(in.Path) {
		return host.ExistFile{}, fs.ErrInvalid
	}
	if !under(in.Path, s.prefix) {
		return s.staging.Exists(ctx, in)
	}
	ok, err := s.disk.Exists(ctx, in.Path)
	return host.ExistFile{Exist: ok}, err
}

func (s *FinalDisk) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if !diskKey(key) {
		return nil, fs.ErrInvalid
	}
	if !under(key, s.prefix) {
		return s.staging.Open(ctx, key)
	}
	file, err := s.disk.ReadStream(ctx, key)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func (s *FinalDisk) Delete(ctx context.Context, key string) error {
	return s.DeleteBatch(ctx, []string{key})
}

func (s *FinalDisk) DeleteBatch(ctx context.Context, keys []string) error {
	var staged, finished []string
	for _, key := range keys {
		if !diskKey(key) {
			return fs.ErrInvalid
		}
		if under(key, s.prefix) {
			finished = append(finished, key)
		} else {
			staged = append(staged, key)
		}
	}
	if len(staged) > 0 {
		if err := s.staging.DeleteBatch(ctx, staged); err != nil {
			return err
		}
	}
	for _, key := range finished {
		if err := s.disk.Delete(ctx, key); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

func diskKey(key string) bool {
	return key != "." && fs.ValidPath(key) && !strings.ContainsAny(key, "\\\x00")
}

func under(key, prefix string) bool {
	return key == prefix || strings.HasPrefix(key, prefix+"/")
}
