package snapshot

import (
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "example.com/card-attrs/proto/core/v1"
)

func TestLoadPreviousVersion(t *testing.T) {
	const (
		hash    = "ef40a7b7"
		corrupt = pb.AttemptResult_ATTEMPT_RESULT_CRC_MISMATCH
		foreign = pb.AttemptResult_ATTEMPT_RESULT_SCHEMA_MISMATCH
	)
	keys := []*pb.Key{{Name: "weight", Type: pb.KeyType_KEY_TYPE_FLOAT, Encoding: pb.Encoding_ENCODING_NUM}}
	for _, tc := range []struct {
		name, secondHash string
		damage           bool
		want             pb.AttemptResult
	}{
		{"file corruption", hash, true, corrupt},
		{"other schema", "abababab", false, foreign},
		{"CRC checked before schema", "abababab", true, corrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := Disk{Dir: t.TempDir(), Partitions: 8, Keep: 2}
			rows := testRows{
				{Article: 10, Version: 2, Cells: []*pb.Cell{{Status: pb.CellStatus_CELL_STATUS_PRESENT, FloatValue: 18.4}}},
				{Article: 11, Version: 7, Deleted: true},
			}
			if _, err := d.Write(rows, hash, map[int32]int64{2: 17}, 1234); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Write(testRows{}, tc.secondHash, map[int32]int64{2: 87}, 2345); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(d.path(3), 0o750); err != nil {
				t.Fatal(err)
			}
			if tc.damage {
				p := filepath.Join(d.path(2), "part-007.bin")
				if err := os.WriteFile(p, []byte(partitionHeader+"x"), 0o640); err != nil {
					t.Fatal(err)
				}
			}
			b, resp := d.Load(keys, hash)
			if b == nil || resp.Version != 1 || resp.Rows != 1 || resp.Offsets[2] != 17 || resp.CreatedUnixMs != 1000 ||
				len(resp.Attempts) != 2 || resp.Attempts[0].Version != 2 || resp.Attempts[0].Result != tc.want ||
				resp.Attempts[1].Result != pb.AttemptResult_ATTEMPT_RESULT_OK {
				t.Fatalf("fallback: %v", resp)
			}
			for i, row := range rows {
				if !proto.Equal(b.Row(i), row) {
					t.Fatalf("lost row %d: %v", i, b.Row(i))
				}
			}
		})
	}
}

func TestNoUsableVersion(t *testing.T) {
	d := Disk{Dir: filepath.Join(t.TempDir(), "snapshots"), Partitions: 1, Keep: 2}
	if b, r := d.Load(nil, "new"); b != nil || r.Error != "" || len(r.Attempts) != 1 || r.Attempts[0].Result != pb.AttemptResult_ATTEMPT_RESULT_MISSING {
		t.Fatalf("empty directory: %v", r)
	}
	for i := range 2 {
		if _, err := d.Write(testRows{}, "old", nil, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	b, r := d.Load(nil, "new")
	if b != nil || r.Result != pb.LoadResult_LOAD_RESULT_NONE || len(r.Attempts) != 3 ||
		r.Attempts[0].Result != pb.AttemptResult_ATTEMPT_RESULT_SCHEMA_MISMATCH ||
		r.Attempts[1].Result != pb.AttemptResult_ATTEMPT_RESULT_SCHEMA_MISMATCH ||
		r.Attempts[2].Result != pb.AttemptResult_ATTEMPT_RESULT_MISSING {
		t.Fatalf("foreign versions: %v", r)
	}
}

func TestRejectMalformedPartitionWithValidCRC(t *testing.T) {
	d := Disk{Dir: t.TempDir(), Partitions: 1}
	for _, data := range []string{"wrong", partitionHeader + "\x80", partitionHeader + "\x09x", partitionHeader + "\x01\xff"} {
		const name = "part-000.bin"
		if err := os.WriteFile(filepath.Join(d.Dir, name), []byte(data), 0o640); err != nil {
			t.Fatal(err)
		}
		m := manifest{SchemaHash: "same", KafkaOffsets: map[int32]int64{}, CreatedAt: time.Unix(1, 0),
			Files: []partitionFile{{Name: name, CRC32: fmt.Sprintf("%08x", crc32.ChecksumIEEE([]byte(data)))}}}
		if b, result := d.readBase(d.Dir, &m, nil, "same"); b != nil || result != pb.AttemptResult_ATTEMPT_RESULT_CRC_MISMATCH {
			t.Fatalf("accepted malformed partition %q", data)
		}
	}
}
