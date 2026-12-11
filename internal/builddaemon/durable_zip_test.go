package builddaemon

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
)

// Reject NUL bytes before the archive reaches filesystem operations.
func TestDurableArchiveRejectsNULInEntryName(t *testing.T) {
	if err := validateBuildArchivePath("dir\x00file"); err == nil {
		t.Fatal("accepted a NUL byte in a zip path")
	}
}

// archive/zip switches to the ZIP64 end record when the 32-bit directory size
// is 0xffff — not only at the maxima. A forged ZIP64 record behind that switch
// must hit the same intake validation as a count=0xffff archive.
func TestDurableArchiveRejectsZIP64SwitchOnDirectorySize(t *testing.T) {
	b := make([]byte, 56+20+22)
	copy(b, "PK\x06\x06")
	binary.LittleEndian.PutUint64(b[32:], 1<<31) // forged entry count
	binary.LittleEndian.PutUint64(b[40:], 0)     // directory size within limits
	copy(b[56:], "PK\x06\x07")
	copy(b[76:], "PK\x05\x06")
	binary.LittleEndian.PutUint16(b[86:], 1)      // directory records
	binary.LittleEndian.PutUint32(b[88:], 0xffff) // directory size: the ZIP64 switch
	binary.LittleEndian.PutUint32(b[92:], 100)    // directory offset
	err := checkDirectoryBounds(bytes.NewReader(b), int64(len(b)))
	var input *submitInputError
	if !errors.As(err, &input) || input.status != 413 {
		t.Fatalf("got %v", err)
	}
}

// A ZIP32 fallback must not accept a directory range outside the archive.
func TestDurableArchiveRejectsZIP64SwitchWithoutLocator(t *testing.T) {
	b := make([]byte, 22)
	copy(b, "PK\x05\x06")
	binary.LittleEndian.PutUint16(b[10:], 1)
	binary.LittleEndian.PutUint32(b[12:], 0xffff)
	binary.LittleEndian.PutUint32(b[16:], 100)
	if err := checkDirectoryBounds(bytes.NewReader(b), int64(len(b))); err == nil {
		t.Fatal("accepted an archive the standard reader cannot open")
	}
}

// A well-formed ZIP64 archive (markers at the maxima, consistent ZIP64 end
// record and locator) must keep passing intake: no false rejection.
func TestDurableArchiveAcceptsLegitZIP64Archive(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	d, err := zw.Create("Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(d, "FROM scratch"); err != nil {
		t.Fatal(err)
	}
	if _, err := zw.Create("src/app.txt"); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	base := buf.Bytes()
	i := bytes.LastIndex(base, []byte("PK\x05\x06"))
	if i < 0 {
		t.Fatal("no end record")
	}
	records := uint64(binary.LittleEndian.Uint16(base[i+10:]))
	cdSize := uint64(binary.LittleEndian.Uint32(base[i+12:]))
	cdOffset := uint64(binary.LittleEndian.Uint32(base[i+16:]))

	out := append([]byte{}, base[:i]...)
	z64 := make([]byte, 56)
	copy(z64, "PK\x06\x06")
	binary.LittleEndian.PutUint64(z64[4:], 44)
	binary.LittleEndian.PutUint64(z64[24:], records)
	binary.LittleEndian.PutUint64(z64[32:], records)
	binary.LittleEndian.PutUint64(z64[40:], cdSize)
	binary.LittleEndian.PutUint64(z64[48:], cdOffset)
	out = append(out, z64...)
	loc := make([]byte, 20)
	copy(loc, "PK\x06\x07")
	binary.LittleEndian.PutUint64(loc[8:], uint64(i))
	binary.LittleEndian.PutUint32(loc[16:], 1) // total disks: the standard reader requires exactly 1
	out = append(out, loc...)
	out = append(out, base[i:]...)
	e := len(out) - 22
	binary.LittleEndian.PutUint16(out[e+10:], 0xffff)
	binary.LittleEndian.PutUint32(out[e+12:], 0xffffffff)
	binary.LittleEndian.PutUint32(out[e+16:], 0xffffffff)

	image, err := inspectDurableArchive(bytes.NewReader(out), int64(len(out)), "test:tag", 16<<20)
	if err != nil {
		t.Fatalf("rejected legit ZIP64 archive: %v", err)
	}
	if !strings.Contains(image, "test:tag") && image != "" {
		t.Fatalf("image=%q", image)
	}
}

func TestZIP32DirectorySize65535(t *testing.T) {
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	h := &zip.FileHeader{Name: "Dockerfile", Comment: strings.Repeat("a", 65535-46-len("Dockerfile"))}
	f, err := w.CreateHeader(h)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write([]byte("FROM scratch")); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint32(b.Bytes()[b.Len()-10:]); got != 65535 {
		t.Fatal(got)
	}
	if err = checkDirectoryBounds(bytes.NewReader(b.Bytes()), int64(b.Len())); err != nil {
		t.Fatal(err)
	}
}
