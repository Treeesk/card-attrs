package snapshot

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"example.com/card-attrs/core/internal/store"
	pb "example.com/card-attrs/proto/core/v1"
)

// Load выбирает последнюю целую версию с тем же каталогом ключей.
// До завершения всех проверок данные версии остаются локальными.
func (d Disk) Load(keys []*pb.Key, hash string) (*store.Base, *pb.LoadSnapshotResponse) {
	resp := &pb.LoadSnapshotResponse{Result: pb.LoadResult_LOAD_RESULT_NONE}
	_, versions, err := d.versions()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		resp.Error = err.Error()
	}
	slices.Sort(versions)
	for _, version := range slices.Backward(versions) {
		path := d.path(version)
		start := time.Now()
		data, err := os.ReadFile(filepath.Join(path, manifestName))
		if errors.Is(err, os.ErrNotExist) {
			continue // Незавершённая запись.
		}
		var m manifest
		var base *store.Base
		result := pb.AttemptResult_ATTEMPT_RESULT_CRC_MISMATCH
		if err == nil && json.Unmarshal(data, &m) == nil && m.Version == version {
			base, result = d.readBase(path, &m, keys, hash)
		}
		resp.Attempts = append(resp.Attempts, &pb.LoadAttempt{
			Version: version, Result: result, DurationUs: time.Since(start).Microseconds(),
		})
		if base != nil {
			resp.Result = pb.LoadResult_LOAD_RESULT_OK
			resp.Version, resp.Rows = version, base.Live()
			resp.CreatedUnixMs, resp.Offsets = m.CreatedAt.UnixMilli(), m.KafkaOffsets
			return base, resp
		}
	}
	resp.Attempts = append(resp.Attempts, &pb.LoadAttempt{Result: pb.AttemptResult_ATTEMPT_RESULT_MISSING})
	return nil, resp
}

func (d Disk) readBase(path string, m *manifest, keys []*pb.Key, hash string) (*store.Base, pb.AttemptResult) {
	const corrupt = pb.AttemptResult_ATTEMPT_RESULT_CRC_MISMATCH
	if m.CreatedAt.IsZero() || m.CreatedAt.Nanosecond() != 0 || m.SchemaHash == "" || m.KafkaOffsets == nil || len(m.Files) != d.Partitions {
		return nil, corrupt
	}
	for partition, offset := range m.KafkaOffsets {
		if partition < 0 || offset < 0 {
			return nil, corrupt
		}
	}
	rows := make(map[int64]*pb.Row)
	for i, file := range m.Files {
		// Писатель перечисляет файлы в порядке номеров партиций.
		name := fmt.Sprintf("part-%03d.bin", i)
		if file.Name != name {
			return nil, corrupt
		}
		data, err := os.ReadFile(filepath.Join(path, name))
		if err != nil || fmt.Sprintf("%08x", crc32.ChecksumIEEE(data)) != file.CRC32 {
			return nil, corrupt
		}
		records, ok := bytes.CutPrefix(data, []byte(partitionHeader))
		if !ok {
			return nil, corrupt
		}
		// Для чужой схемы всё равно проверяем CRC каждого файла.
		if m.SchemaHash == hash && !d.readRows(records, i, file.Rows, rows) {
			return nil, corrupt
		}
	}
	if m.SchemaHash != hash {
		return nil, pb.AttemptResult_ATTEMPT_RESULT_SCHEMA_MISMATCH
	}
	base, err := store.New(keys, rows)
	if err != nil {
		return nil, corrupt
	}
	return base, pb.AttemptResult_ATTEMPT_RESULT_OK
}

func (d Disk) readRows(data []byte, partition int, wantLive int64, rows map[int64]*pb.Row) bool {
	var live int64
	for len(data) > 0 {
		size, n := binary.Uvarint(data)
		if n <= 0 || size == 0 || size > uint64(len(data)-n) {
			return false
		}
		end := n + int(size)
		row := new(pb.Row)
		if err := proto.Unmarshal(data[n:end], row); err != nil {
			return false
		}
		if rows[row.Article] != nil || partitionIndex(row.Article, d.Partitions) != partition {
			return false
		}
		rows[row.Article] = row
		if !row.Deleted {
			live++
		}
		data = data[end:]
	}
	return live == wantLive
}
