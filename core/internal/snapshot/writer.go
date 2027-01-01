// Package snapshot записывает версии снапшотов и их манифесты.
package snapshot

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"hash/fnv"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	pb "example.com/card-attrs/proto/core/v1"
)

const (
	manifestName    = "manifest.json"
	partitionHeader = "CASP\x01\x00"
)

// Rows предоставляет неизменяемые строки базы, включая отметки об удалении.
type Rows interface {
	Len() int
	Row(i int) *pb.Row
}

// Disk хранит параметры каталога и ротации снапшотов.
type Disk struct {
	Dir              string
	Partitions, Keep int
}

type manifest struct {
	Version      int64           `json:"version"`
	SchemaHash   string          `json:"schema_hash"`
	CreatedAt    string          `json:"created_at"`
	KafkaOffsets map[int32]int64 `json:"kafka_offsets"`
	Files        []partitionFile `json:"files"`
}

type partitionFile struct {
	Name  string `json:"name"`
	CRC32 string `json:"crc32"`
	Rows  int64  `json:"rows"`
}

// Write записывает версию и ротирует старые версии после коммита.
// Ядро сериализует вызовы Write для одного каталога.
func (d Disk) Write(base Rows, schemaHash string, offsets map[int32]int64, nowMS int64) (int64, error) {
	if d.Partitions < 1 || d.Keep < 1 {
		return 0, fmt.Errorf("invalid snapshot configuration: partitions=%d, keep=%d", d.Partitions, d.Keep)
	}
	if err := os.MkdirAll(d.Dir, 0o750); err != nil {
		return 0, fmt.Errorf("create snapshot directory: %w", err)
	}
	version, existing, err := d.nextVersion()
	if err != nil {
		return 0, err
	}

	path := d.path(version)
	if err := os.Mkdir(path, 0o750); err != nil {
		return 0, fmt.Errorf("create snapshot version %d: %w", version, err)
	}
	committed := false
	defer func() {
		if !committed {
			removeVersion(path)
		}
	}()

	files, err := writePartitions(path, base, d.Partitions)
	if err != nil {
		return 0, err
	}
	if offsets == nil {
		offsets = map[int32]int64{}
	}
	m := manifest{
		Version:      version,
		SchemaHash:   schemaHash,
		CreatedAt:    time.UnixMilli(nowMS).UTC().Truncate(time.Second).Format(time.RFC3339),
		KafkaOffsets: offsets,
		Files:        files,
	}
	if err := writeManifest(path, m); err != nil {
		return 0, fmt.Errorf("write manifest for snapshot %d: %w", version, err)
	}
	if err := syncDirectory(path); err != nil {
		return 0, fmt.Errorf("sync snapshot version directory: %w", err)
	}
	if err := syncDirectory(d.Dir); err != nil {
		return 0, fmt.Errorf("sync snapshot parent directory: %w", err)
	}
	committed = true
	d.prune(existing)
	return version, nil
}

func (d Disk) path(version int64) string {
	return filepath.Join(d.Dir, strconv.FormatInt(version, 10))
}

// HasSnapshot сообщает, есть ли версия с манифестом, без загрузки её данных.
func (d Disk) HasSnapshot() (bool, error) {
	_, versions, err := d.versions()
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, v := range versions {
		found, err := hasManifest(d.path(v))
		if found || err != nil {
			return found, err
		}
	}
	return false, nil
}

func (d Disk) nextVersion() (int64, []int64, error) {
	latest, versions, err := d.versions()
	if err != nil {
		return 0, nil, err
	}
	if latest == math.MaxInt64 {
		return 0, nil, fmt.Errorf("snapshot version exhausted at %d", latest)
	}
	return latest + 1, versions, nil
}

func (d Disk) versions() (int64, []int64, error) {
	entries, err := os.ReadDir(d.Dir)
	if err != nil {
		return 0, nil, fmt.Errorf("list snapshots: %w", err)
	}
	var versions []int64
	var latest int64
	for _, entry := range entries {
		v, err := strconv.ParseInt(entry.Name(), 10, 64)
		if err != nil || v <= 0 || strconv.FormatInt(v, 10) != entry.Name() {
			continue
		}
		latest = max(latest, v)
		if entry.IsDir() {
			versions = append(versions, v)
		}
	}
	return latest, versions, nil
}

func (d Disk) prune(versions []int64) {
	slices.Sort(versions)
	kept := 1 // Новая версия уже записана.
	for _, version := range slices.Backward(versions) {
		path := d.path(version)
		found, err := hasManifest(path)
		if err != nil {
			logPruneFailure(path, err)
			return // При неизвестном статусе версии сохраняем предыдущие копии.
		}
		if !found {
			continue
		}
		if kept < d.Keep {
			kept++
			continue
		}
		removeVersion(path)
	}
}

func hasManifest(path string) (bool, error) {
	info, err := os.Lstat(filepath.Join(path, manifestName))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return info.Mode().IsRegular(), nil
}

func removeVersion(path string) {
	if err := os.RemoveAll(path); err != nil {
		logPruneFailure(path, err)
	}
}

func logPruneFailure(path string, err error) {
	slog.Warn("snapshot cleanup failed", "event", "snapshot_prune_failed", "path", path, "error", err)
}

func writePartitions(path string, base Rows, count int) ([]partitionFile, error) {
	type partition struct {
		out *pendingFile
		crc hash.Hash32
	}
	streams := make([]partition, count)
	defer func() {
		for _, part := range streams {
			if part.out != nil {
				part.out.close()
			}
		}
	}()

	files := make([]partitionFile, count)
	for i := range streams {
		name := fmt.Sprintf("part-%03d.bin", i)
		crc := crc32.NewIEEE()
		out, err := newPendingFile(filepath.Join(path, name), crc)
		if err != nil {
			return nil, fmt.Errorf("open partition %d: %w", i, err)
		}
		streams[i] = partition{out: out, crc: crc}
		files[i].Name = name
		if _, err := out.buf.WriteString(partitionHeader); err != nil {
			return nil, fmt.Errorf("write partition %d header: %w", i, err)
		}
	}

	var data []byte
	var size [binary.MaxVarintLen64]byte
	for i := 0; i < base.Len(); i++ {
		row := base.Row(i)
		if row == nil {
			return nil, fmt.Errorf("missing snapshot row at position %d", i)
		}
		p := partitionIndex(row.GetArticle(), count)
		var err error
		data, err = proto.MarshalOptions{}.MarshalAppend(data[:0], row)
		if err != nil {
			return nil, fmt.Errorf("encode snapshot row %d: %w", row.GetArticle(), err)
		}
		n := binary.PutUvarint(size[:], uint64(len(data)))
		buf := streams[p].out.buf
		if _, err := buf.Write(size[:n]); err != nil {
			return nil, fmt.Errorf("write partition %d row length: %w", p, err)
		}
		if _, err := buf.Write(data); err != nil {
			return nil, fmt.Errorf("write partition %d row: %w", p, err)
		}
		if !row.GetDeleted() {
			files[p].Rows++
		}
	}

	for i, part := range streams {
		if err := part.out.commit(); err != nil {
			return nil, fmt.Errorf("commit partition %d: %w", i, err)
		}
		files[i].CRC32 = fmt.Sprintf("%08x", part.crc.Sum32())
	}
	return files, nil
}

func partitionIndex(article int64, count int) int {
	var id [8]byte
	binary.LittleEndian.PutUint64(id[:], uint64(article))
	h := fnv.New64a()
	_, _ = h.Write(id[:])
	return int(h.Sum64() % uint64(count))
}

func writeManifest(path string, m manifest) error {
	out, err := newPendingFile(filepath.Join(path, manifestName), nil)
	if err != nil {
		return err
	}
	defer out.close()
	if err := json.NewEncoder(out.buf).Encode(m); err != nil {
		return err
	}
	return out.commit()
}

type pendingFile struct {
	path string
	file *os.File
	buf  *bufio.Writer
}

func newPendingFile(path string, checksum hash.Hash32) (*pendingFile, error) {
	file, err := os.OpenFile(path+".tmp", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return nil, err
	}
	var out io.Writer = file
	if checksum != nil {
		out = io.MultiWriter(file, checksum)
	}
	return &pendingFile{path: path, file: file, buf: bufio.NewWriter(out)}, nil
}

func (p *pendingFile) commit() error {
	if err := p.buf.Flush(); err != nil {
		return err
	}
	if err := p.file.Sync(); err != nil {
		return err
	}
	err := p.file.Close()
	p.file = nil
	if err != nil {
		return err
	}
	return os.Rename(p.path+".tmp", p.path)
}

func (p *pendingFile) close() {
	if p.file != nil {
		_ = p.file.Close()
	}
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
