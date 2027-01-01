package snapshot

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "example.com/card-attrs/proto/core/v1"
)

type testRows []*pb.Row

func (r testRows) Len() int          { return len(r) }
func (r testRows) Row(i int) *pb.Row { return r[i] }

func TestWriteManifestAndPartitions(t *testing.T) {
	d := Disk{Dir: t.TempDir(), Partitions: 8, Keep: 2}
	rows := testRows{
		{Article: 10, Version: 2, UpdatedAtUnixNano: 42, Cells: []*pb.Cell{
			{Status: pb.CellStatus_CELL_STATUS_PRESENT, StrValue: "Россия"},
			{Status: pb.CellStatus_CELL_STATUS_PRESENT, FloatValue: 18.4},
			{Status: pb.CellStatus_CELL_STATUS_UNPARSED},
		}},
		{Article: 11, Version: 3, Deleted: true},
	}
	offsets := map[int32]int64{0: 412, 1: 398, 2: 405}
	const hash = "ef40a7b7"
	version, err := d.Write(rows, hash, offsets, 1768473668123)
	if err != nil || version != 1 {
		t.Fatalf("Write() = (%d, %v), want (1, nil)", version, err)
	}

	path := filepath.Join(d.Dir, "1")
	var m manifest
	if err := json.Unmarshal(readFile(t, path, manifestName), &m); err != nil {
		t.Fatal(err)
	}
	if m.Version != version || m.SchemaHash != hash || m.CreatedAt != "2026-01-15T10:41:08Z" ||
		!maps.Equal(m.KafkaOffsets, offsets) || len(m.Files) != d.Partitions {
		t.Fatalf("manifest = %+v", m)
	}
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) != d.Partitions+1 {
		t.Fatalf("ReadDir() = (%v, %v), want partition and manifest files only", entries, err)
	}

	got := make(map[int64]*pb.Row)
	for i, file := range m.Files {
		if name := fmt.Sprintf("part-%03d.bin", i); file.Name != name {
			t.Fatalf("partition %d: name = %s, want %s", i, file.Name, name)
		}
		data := readFile(t, path, file.Name)
		if want := fmt.Sprintf("%08x", crc32.ChecksumIEEE(data)); file.CRC32 != want {
			t.Fatalf("partition %d: crc32 = %s, want %s", i, file.CRC32, want)
		}
		var live int64
		for _, row := range decodePartition(t, data) {
			if p := partitionIndex(row.GetArticle(), d.Partitions); p != i {
				t.Fatalf("article %d in partition %d, want %d", row.GetArticle(), i, p)
			}
			if got[row.GetArticle()] != nil {
				t.Fatalf("repeated article %d", row.GetArticle())
			}
			got[row.GetArticle()] = row
			if !row.GetDeleted() {
				live++
			}
		}
		if file.Rows != live {
			t.Fatalf("partition %d: rows = %d, want %d", i, file.Rows, live)
		}
	}
	for _, row := range rows {
		if v := got[row.GetArticle()]; !proto.Equal(v, row) {
			t.Errorf("decoded row %v, want %v", v, row)
		}
	}
	if len(got) != len(rows) {
		t.Fatalf("decoded %d records, want %d", len(got), len(rows))
	}
}

func TestWriteRotatesCommittedVersions(t *testing.T) {
	d := Disk{Dir: t.TempDir(), Partitions: 2, Keep: 2}
	for _, dir := range []string{"7", "99", "other"} {
		if err := os.Mkdir(filepath.Join(d.Dir, dir), 0o750); err != nil {
			t.Fatal(err)
		}
	}
	// Испорченный манифест учитывается при ротации, незавершённый каталог — при нумерации.
	oldManifest := filepath.Join(d.Dir, "7", manifestName)
	if err := os.WriteFile(oldManifest, []byte("damaged"), 0o640); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int64{100, 101, 102} {
		v, err := d.Write(testRows{}, "ef40a7b7", nil, 0)
		if err != nil || v != want {
			t.Fatalf("Write() = (%d, %v), want (%d, nil)", v, err, want)
		}
		if want == 100 {
			_ = readFile(t, filepath.Join(d.Dir, "7"), manifestName)
		}
	}
	for _, name := range []string{"7", "100"} {
		if _, err := os.Stat(filepath.Join(d.Dir, name)); !os.IsNotExist(err) {
			t.Errorf("expected pruned version %s, stat error %v", name, err)
		}
	}
	for _, name := range []string{"101", "102"} {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(readFile(t, filepath.Join(d.Dir, name), manifestName), &fields); err != nil {
			t.Fatal(err)
		}
		if got := string(fields["kafka_offsets"]); got != "{}" {
			t.Errorf("empty offsets: %s, want {}", got)
		}
	}
	if info, err := os.Stat(filepath.Join(d.Dir, "other")); err != nil || !info.IsDir() {
		t.Fatalf("unrelated directory missing: %v", err)
	}
}

func TestFailedWritePreservesPreviousVersion(t *testing.T) {
	d := Disk{Dir: t.TempDir(), Partitions: 2, Keep: 1}
	if _, err := d.Write(testRows{{Article: 1}}, "ef40a7b7", nil, 0); err != nil {
		t.Fatal(err)
	}
	previous := readFile(t, filepath.Join(d.Dir, "1"), manifestName)
	_, err := d.Write(testRows{{Article: 2}, nil}, "ef40a7b7", nil, 1000)
	if err == nil {
		t.Fatal("Write() unexpectedly accepted a missing row")
	}
	if got := readFile(t, filepath.Join(d.Dir, "1"), manifestName); !bytes.Equal(got, previous) {
		t.Fatal("previous manifest was changed")
	}
	if _, err := os.Stat(filepath.Join(d.Dir, "2", manifestName)); !os.IsNotExist(err) {
		t.Fatalf("failed write left a committed version: %v", err)
	}
}

func TestHasSnapshot(t *testing.T) {
	d := Disk{Dir: filepath.Join(t.TempDir(), "snapshots"), Partitions: 2, Keep: 1}
	if ok, err := d.HasSnapshot(); ok || err != nil {
		t.Fatalf("absent directory: HasSnapshot() = (%t, %v), want (false, nil)", ok, err)
	}
	if err := os.MkdirAll(filepath.Join(d.Dir, "1"), 0o750); err != nil {
		t.Fatal(err)
	}
	if ok, err := d.HasSnapshot(); ok || err != nil {
		t.Fatalf("no manifest: HasSnapshot() = (%t, %v), want (false, nil)", ok, err)
	}
	if _, err := d.Write(testRows{}, "ef40a7b7", nil, 0); err != nil {
		t.Fatal(err)
	}
	if ok, err := d.HasSnapshot(); !ok || err != nil {
		t.Fatalf("committed version: HasSnapshot() = (%t, %v), want (true, nil)", ok, err)
	}
}

func decodePartition(t *testing.T, data []byte) []*pb.Row {
	t.Helper()
	data, ok := bytes.CutPrefix(data, []byte("CASP\x01\x00"))
	if !ok {
		t.Fatal("partition file has invalid magic or version")
	}
	var rows []*pb.Row
	for len(data) > 0 {
		size, n := binary.Uvarint(data)
		if n <= 0 || size > uint64(len(data)-n) {
			t.Fatal("partition file has invalid record length")
		}
		end := n + int(size)
		row := new(pb.Row)
		if err := proto.Unmarshal(data[n:end], row); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
		data = data[end:]
	}
	return rows
}

func readFile(t *testing.T, dir, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}
