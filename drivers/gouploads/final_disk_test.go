package gouploads_test

import (
	"errors"
	"io/fs"
	"strings"
	"testing"

	"github.com/assurrussa/gouploads/host"
	"go.laravel.com/storage"

	laraveluploads "github.com/assurrussa/laravel-go-uploads/drivers/gouploads"
)

func TestFinalDiskRequiresCanonicalPrefix(t *testing.T) {
	staging := host.Storage(new(stagingOnly))
	disk := storage.Use("local")
	for _, tc := range []struct {
		prefix string
		valid  bool
	}{
		{prefix: "media/products", valid: true},
		{prefix: "media_v1/product-photos", valid: true},
		{prefix: "Media/Products"},
		{prefix: "product--photos"},
		{prefix: "media/My Photos"},
		{prefix: "media/photos-"},
		{prefix: "media/-photos"},
		{prefix: "media/images.png"},
		{prefix: "media/папка"},
		{prefix: "media//products"},
		{prefix: "media/products/"},
		{prefix: "tmp/products"},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			_, err := laraveluploads.NewFinalDisk(staging, disk, tc.prefix)
			if (err == nil) != tc.valid {
				t.Fatalf("prefix %q: valid=%t, got %v", tc.prefix, tc.valid, err)
			}
		})
	}
}

func TestFinalDiskRejectsPersistOutsideConfiguredPrefix(t *testing.T) {
	staging := new(stagingOnly)
	disk, err := laraveluploads.NewFinalDisk(staging, storage.Use("local"), "media/products")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"media/product", "media/products-old/item", "tmp/uploads"} {
		_, err = disk.SavePersist(t.Context(), host.SaveFileInput{
			Dir: dir, FileName: "main.pdf", Reader: strings.NewReader("pdf"), Size: 3, MimeType: "application/pdf",
		})
		if !errors.Is(err, fs.ErrInvalid) {
			t.Errorf("persist %q: want invalid destination, got %v", dir, err)
		}
	}
}

// A persist call on staging would invoke the nil embedded storage and fail
// the test. The adapter must reject it without touching either storage.
type stagingOnly struct{ host.Storage }
