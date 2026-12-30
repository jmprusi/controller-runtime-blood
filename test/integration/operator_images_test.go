//go:build images

package integration

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"debug/elf"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type imageEntry struct {
	mode int64
	data []byte
}

func readImageTar(t *testing.T, data []byte) map[string]imageEntry {
	t.Helper()
	r := tar.NewReader(bytes.NewReader(data))
	out := map[string]imageEntry{}
	for {
		h, err := r.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out[h.Name]; ok || !filepath.IsLocal(h.Name) || h.Typeflag != tar.TypeReg || h.Mode&022 != 0 {
			t.Fatalf("unexpected tar member: %v", h)
		}
		raw, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		out[h.Name] = imageEntry{h.Mode, raw}
	}
}

type ociDescriptor struct {
	Digest      string
	Size        int
	MediaType   string
	Annotations map[string]string
	Platform    struct{ Architecture, OS string }
}

func (d ociDescriptor) path() string {
	return "blobs/sha256/" + strings.TrimPrefix(d.Digest, "sha256:")
}
func (d ociDescriptor) blob(t *testing.T, files map[string]imageEntry, suffix string) []byte {
	t.Helper()
	b := files[d.path()].data
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256(b))
	if d.Digest != digest || len(b) != d.Size || len(b) == 0 || d.MediaType != "application/vnd.oci.image."+suffix {
		t.Fatalf("invalid descriptor %+v for %d bytes with digest %s", d, len(b), digest)
	}
	return b
}

func TestOperatorImages(t *testing.T) {
	const tag = "localhost/greeting-operator:lab"
	for arch, machine := range map[string]elf.Machine{"arm64": elf.EM_AARCH64, "amd64": elf.EM_X86_64} {
		t.Run(arch, func(t *testing.T) {
			raw, err := os.ReadFile("../../.build/greeting-linux-" + arch + ".tar")
			if err != nil {
				t.Fatal(err)
			}
			load := func(data []byte, out any) {
				t.Helper()
				if err := json.Unmarshal(data, out); err != nil {
					t.Fatal(err)
				}
			}
			files := readImageTar(t, raw)
			var layout struct{ ImageLayoutVersion string }
			load(files["oci-layout"].data, &layout)
			var index struct {
				SchemaVersion int
				Manifests     []ociDescriptor
			}
			load(files["index.json"].data, &index)
			if index.SchemaVersion != 2 || layout.ImageLayoutVersion != "1.0.0" || len(index.Manifests) != 1 {
				t.Fatalf("invalid image index %+v", index)
			}
			d := index.Manifests[0]
			if d.Annotations["org.opencontainers.image.ref.name"] != tag || d.Platform.Architecture != arch || d.Platform.OS != "linux" {
				t.Fatalf("invalid image platform or tag %+v", d)
			}
			var manifest struct {
				SchemaVersion int
				Config        ociDescriptor
				Layers        []ociDescriptor
			}
			load(d.blob(t, files, "manifest.v1+json"), &manifest)
			if manifest.SchemaVersion != 2 || len(manifest.Layers) != 1 {
				t.Fatalf("expected a single OCI layer %+v", manifest)
			}
			layer := manifest.Layers[0]
			var config struct {
				Architecture, OS string
				Config           struct {
					User       string
					Entrypoint []string
				}
				RootFS struct {
					Type    string
					DiffIDs []string `json:"diff_ids"`
				}
			}
			load(manifest.Config.blob(t, files, "config.v1+json"), &config)
			if config.Architecture != arch || config.OS != "linux" || config.Config.User != "65532:65532" ||
				!slices.Equal(config.Config.Entrypoint, []string{"/greeting"}) || config.RootFS.Type != "layers" || !slices.Equal(config.RootFS.DiffIDs, []string{layer.Digest}) {
				t.Fatalf("incorrect image configuration %+v", config)
			}
			var docker []struct {
				Config           string
				RepoTags, Layers []string
			}
			load(files["manifest.json"].data, &docker)
			if len(docker) != 1 || docker[0].Config != manifest.Config.path() || !slices.Equal(docker[0].RepoTags, []string{tag}) || !slices.Equal(docker[0].Layers, []string{layer.path()}) {
				t.Fatalf("docker and OCI records differ: %+v", docker)
			}
			fs := readImageTar(t, layer.blob(t, files, "layer.v1.tar"))
			if len(fs) != 2 || fs["greeting"].mode != 0555 || !bytes.Contains(fs["LICENSE.blood"].data, []byte("MIT License")) {
				t.Fatal("expected only executable and license")
			}
			app, err := elf.NewFile(bytes.NewReader(fs["greeting"].data))
			if err != nil {
				t.Fatal(err)
			}
			defer app.Close()
			if app.Type != elf.ET_EXEC || app.Machine != machine || app.Class != elf.ELFCLASS64 {
				t.Fatalf("invalid executable: %+v", app.FileHeader)
			}
			executable := false
			for _, p := range app.Progs {
				if p.Type == elf.PT_INTERP || p.Type == elf.PT_DYNAMIC {
					t.Fatal("image depends on an unavailable runtime loader")
				}
				if p.Type == elf.PT_LOAD && p.Flags&elf.PF_X != 0 && p.Vaddr <= app.Entry && app.Entry-p.Vaddr < p.Filesz {
					executable = true
				}
			}
			if !executable {
				t.Fatal("entry point outside executable segment")
			}
			t.Logf("%s  %d bytes  manifest %s", app.Machine, len(fs["greeting"].data), d.Digest)
		})
	}
}
