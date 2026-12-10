package mediaresizer_test

import (
	"testing"

	"github.com/assurrussa/gouploads/host"
	resizer "github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

func TestFindReadyDerivativeWithoutConfiguredProcessor(t *testing.T) {
	t.Parallel()
	file := host.File{ID: 1, FileType: host.FileTypeVideo}
	key := "media/video/flint-resized-test.mp4"
	file.SetData(&host.FileData{Presets: map[host.PresetName]host.FilePreset{
		"main":               {PresetName: "main", RelativePath: originalKey, Size: 8},
		"flint-resized-test": {PresetName: "flint-resized-test", RelativePath: key, Size: 5, ChecksumSHA256: "hash", MimeType: "video/mp4", MediaType: "video"},
	}})
	if got := resizer.FindReadyDerivative(file, originalKey, "video", "mp4"); got != key {
		t.Fatalf("already processed copy should stay readable, got %q", got)
	}
	if got := resizer.FindReadyDerivative(file, "media/video/replaced.mp4", "video", "mp4"); got != "" {
		t.Fatalf("copied key for wrong original: %q", got)
	}
	data := file.GetData()
	preset := data.Presets["flint-resized-test"]
	preset.ChecksumSHA256 = ""
	data.Presets["flint-resized-test"] = preset
	file.SetData(data)
	if got := resizer.FindReadyDerivative(file, originalKey, "video", "mp4"); got != "" {
		t.Fatalf("returned a reserved copy: %q", got)
	}
}
