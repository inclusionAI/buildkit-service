package builddaemon

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"path"
	"strings"

	"github.com/inclusionAI/buildkit-service/pkg/dockerfilepreprocess"
)

const (
	maxDurableDirectory  = 8 << 20
	maxDurableZipEntries = 32768
	maxDurableDockerfile = 2 << 20
	maxDurableMetadata   = 64 << 10
)

// Limit reads by archive/zip too: a forged end record may understate its actual directory.
type zipInspectionReader struct {
	source  io.ReaderAt
	allowed int64
	readErr error
}

func (r *zipInspectionReader) ReadAt(p []byte, off int64) (int, error) {
	if int64(len(p)) > r.allowed {
		return 0, &submitInputError{413, "ZIP inspection limit exceeded"}
	}
	n, err := r.source.ReadAt(p, off)
	r.allowed -= int64(n)
	if err != nil && !errors.Is(err, io.EOF) {
		r.readErr = err
	}
	return n, err
}

// archive/zip may preallocate using the entry count in the ZIP64 end record.
// Validate that count before passing control to the standard archive reader.
func checkDirectoryBounds(r io.ReaderAt, size int64) error {
	const eocd = 22
	if size < eocd {
		return badInput("invalid ZIP archive")
	}
	tailLen := min(int64(eocd+65535), size)
	tail := make([]byte, tailLen)
	if _, err := r.ReadAt(tail, size-tailLen); err != nil {
		return err
	}
	i := bytes.LastIndex(tail[:len(tail)-eocd+4], []byte("PK\x05\x06"))
	if i < 0 {
		return badInput("invalid ZIP directory")
	}
	end := tail[i:]
	if eocd+int(binary.LittleEndian.Uint16(end[20:])) != len(end) {
		return badInput("invalid ZIP directory trailer")
	}
	count := uint64(binary.LittleEndian.Uint16(end[10:]))
	length := uint64(binary.LittleEndian.Uint32(end[12:]))
	offset := uint64(binary.LittleEndian.Uint32(end[16:]))
	// The switch condition must match archive/zip's reader exactly (go1.25
	// reader.go readDirectoryEnd: records==0xffff || size==0xffff ||
	// offset==0xffffffff). size==0xffff alone makes the standard reader load
	// the ZIP64 end record — whose declared directory size goes straight into
	// make() before any read — so the ZIP64 record must be validated here
	// first. Anything the standard reader would mishandle is rejected.
	if count == 65535 || length == 0xffff || length == 0xffffffff || offset == 0xffffffff {
		pos := size - tailLen + int64(i)
		var locator [20]byte
		if pos < 20 {
			return badInput("invalid ZIP64 locator")
		}
		if _, err := r.ReadAt(locator[:], pos-20); err != nil {
			return err
		}
		if string(locator[:4]) != "PK\x06\x07" {
			if length == 0xffff && count <= maxDurableZipEntries && offset != 0xffffffff && offset+length <= uint64(pos) {
				return nil // ZIP32 can have exactly 65535 directory bytes.
			}
			return badInput("missing ZIP64 locator")
		}
		zip64Pos := binary.LittleEndian.Uint64(locator[8:])
		if size < 56 || zip64Pos > uint64(size-56) {
			return badInput("invalid ZIP64 offset")
		}
		var z [56]byte
		if _, err := r.ReadAt(z[:], int64(zip64Pos)); err != nil {
			return err
		}
		if string(z[:4]) != "PK\x06\x06" {
			return badInput("invalid ZIP64 directory")
		}
		count = binary.LittleEndian.Uint64(z[32:])
		length = binary.LittleEndian.Uint64(z[40:])
	}
	if count > maxDurableZipEntries || length > maxDurableDirectory {
		return &submitInputError{413, "ZIP directory exceeds intake limit"}
	}
	return nil
}
func inspectDurableArchive(at io.ReaderAt, size int64, override string, expandedLimit int64) (image string, resultErr error) {
	r := &zipInspectionReader{source: at, allowed: maxDurableDirectory + 2*maxDurableDockerfile + (1 << 20)}
	defer func() {
		if r.readErr != nil {
			resultErr = r.readErr
		}
	}()
	if err := checkDirectoryBounds(r, size); err != nil {
		return "", err
	}
	z, err := zip.NewReader(r, size)
	if err != nil {
		var input *submitInputError
		if errors.As(err, &input) {
			return "", err
		}
		return "", badInput("invalid ZIP archive")
	}
	if len(z.File) > maxDurableZipEntries {
		return "", &submitInputError{413, "too many ZIP entries"}
	}
	var expanded uint64
	files := make(map[string]*zip.File)
	candidates := 0
	root := ""
	for _, f := range z.File {
		if err := validateBuildArchivePath(f.Name); err != nil {
			return "", badInput(err.Error())
		}
		if f.UncompressedSize64 > uint64(expandedLimit)-expanded {
			return "", &submitInputError{413, "expanded archive exceeds intake limit"}
		}
		expanded += f.UncompressedSize64
		if f.FileInfo().IsDir() {
			continue
		}
		name := path.Clean(f.Name)
		// Old unzip replaces duplicate entries; only the final metadata/Dockerfile participates.
		if strings.Count(name, "/") > 1 {
			continue
		}
		base := path.Base(name)
		if base != "Dockerfile" && base != "metadata.json" {
			continue
		}
		if _, exists := files[name]; !exists && base == "Dockerfile" {
			candidates++
			root = path.Dir(name)
		}
		files[name] = f
	}
	switch {
	case files["Dockerfile"] != nil:
		root = "."
	case candidates != 1:
		return "", badInput("zip must contain Dockerfile at root or in one top-level directory")
	}
	read := func(f *zip.File, limit int64) ([]byte, error) {
		if f.UncompressedSize64 > uint64(limit) || f.CompressedSize64 > uint64(limit+65536) {
			return nil, &submitInputError{413, "ZIP metadata or Dockerfile exceeds limit"}
		}
		rc, err := f.Open()
		if err != nil {
			return nil, badInput("invalid ZIP entry")
		}
		defer rc.Close()
		b, err := io.ReadAll(io.LimitReader(rc, limit+1))
		if err != nil || int64(len(b)) > limit || uint64(len(b)) != f.UncompressedSize64 {
			return nil, badInput("invalid ZIP entry contents")
		}
		return b, nil
	}
	dockerfile, err := read(files[path.Join(root, "Dockerfile")], maxDurableDockerfile)
	if err != nil {
		return "", err
	}
	if _, _, err := dockerfilepreprocess.TransformLegacyHeredocs(dockerfile); err != nil {
		return "", badInput(err.Error())
	}
	if image := strings.TrimSpace(override); image != "" {
		return image, nil
	}
	f := files[path.Join(root, "metadata.json")]
	if f == nil {
		return "", badInput("image is required when metadata.json is missing")
	}
	raw, err := read(f, maxDurableMetadata)
	if err != nil {
		return "", err
	}
	var meta imageMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return "", badInput("invalid metadata.json")
	}
	if image := strings.TrimSpace(meta.Target); image != "" {
		return image, nil
	}
	return "", badInput("image is required when metadata.json target is empty")
}
