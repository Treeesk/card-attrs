package store

import (
	"strconv"
	"testing"

	"google.golang.org/protobuf/proto"

	"example.com/card-attrs/internal/dataset"
	pb "example.com/card-attrs/proto/core/v1"
)

func testKeys() []*pb.Key {
	return []*pb.Key{
		{Name: dataset.KeyCountry, Type: pb.KeyType_KEY_TYPE_STRING, Encoding: pb.Encoding_ENCODING_DICT},
		{Name: dataset.KeyItems, Type: pb.KeyType_KEY_TYPE_INT, Encoding: pb.Encoding_ENCODING_NUM},
		{Name: dataset.KeyWeight, Type: pb.KeyType_KEY_TYPE_FLOAT, Encoding: pb.Encoding_ENCODING_NUM},
		{Name: dataset.KeyCert, Type: pb.KeyType_KEY_TYPE_STRING, Encoding: pb.Encoding_ENCODING_SPARSE},
	}
}

func TestBootstrapColumns(t *testing.T) {
	fixture := dataset.BootstrapRows(dataset.KeyItems)
	rows := make(map[int64]*pb.Row, len(fixture))
	for _, src := range fixture {
		row := &pb.Row{Article: src.Article, Version: src.Version, UpdatedAtUnixNano: src.UpdatedAt}
		for _, cell := range src.Cells {
			row.Cells = append(row.Cells, &pb.Cell{
				Status: pb.CellStatus(cell.Status), StrValue: cell.Str, IntValue: cell.Int, FloatValue: cell.Float,
			})
		}
		rows[src.Article] = row
	}

	base, err := New(testKeys(), rows)
	if err != nil {
		t.Fatal(err)
	}
	if base.Len() != len(rows) || base.Live() != int64(len(rows)) {
		t.Fatalf("Len = %d, Live = %d, want %d", base.Len(), base.Live(), len(rows))
	}
	for i, src := range fixture {
		if pos, found := base.Find(src.Article); !found || pos != i {
			t.Fatalf("Find(%d) = (%d, %t), want (%d, true)", src.Article, pos, found, i)
		}
		if got, want := base.Row(i), rows[src.Article]; !proto.Equal(got, want) {
			t.Fatalf("Row(%d) = %v, want %v", i, got, want)
		}
	}

	var total int64
	for _, c := range base.ColumnBytes() {
		if c.GetBytes() <= 0 {
			t.Fatalf("nonpositive size of %s: %d", c.GetColumn(), c.GetBytes())
		}
		total += c.GetBytes()
	}
	perRow := float64(total) / float64(base.Len())
	t.Logf("%d bytes for %d rows (%.3f B/row)", total, base.Len(), perRow)
	if perRow > 64 {
		t.Fatalf("base takes %.3f B/row, want at most 64", perRow)
	}
}

func TestDeletedAndImmutableRows(t *testing.T) {
	keys := testKeys()
	rows := map[int64]*pb.Row{
		20: {Article: 20, Version: 3, Deleted: true, Cells: []*pb.Cell{{Status: pb.CellStatus_CELL_STATUS_PRESENT, StrValue: "ignored"}}},
		10: {Article: 10, Version: 2, UpdatedAtUnixNano: 12345, Cells: []*pb.Cell{
			{Status: pb.CellStatus_CELL_STATUS_PRESENT, StrValue: ""},
			{Status: pb.CellStatus_CELL_STATUS_PRESENT, IntValue: 0},
			{Status: pb.CellStatus_CELL_STATUS_PRESENT, FloatValue: 18.4},
			{Status: pb.CellStatus_CELL_STATUS_UNPARSED},
		}},
	}
	base, err := New(keys, rows)
	if err != nil {
		t.Fatal(err)
	}
	if base.Len() != 2 || base.Live() != 1 {
		t.Fatalf("Len = %d, Live = %d, want 2 and 1", base.Len(), base.Live())
	}
	if _, found := base.Find(15); found {
		t.Fatal("found absent article")
	}
	pos, found := base.Find(20)
	if !found || !base.Deleted(pos) {
		t.Fatal("deleted article lost")
	}
	if got := base.Row(pos); got.GetVersion() != 3 || len(got.GetCells()) != 0 {
		t.Fatalf("deleted row = %v, want version 3 and no cells", got)
	}
	for i := range keys {
		if got := base.Cell(pos, i).GetStatus(); got != pb.CellStatus_CELL_STATUS_ABSENT {
			t.Fatalf("status of deleted row's cell %d = %s, want ABSENT", i, got)
		}
	}

	want := proto.CloneOf(rows[10])
	rows[10].Version = 4
	rows[10].Cells[2].FloatValue = 0
	keys[0].Name = "changed"
	r := base.Row(0)
	r.Version = 5
	r.Cells[2].FloatValue = 0
	report := base.ColumnBytes()
	report[0].Bytes = -1
	if got := base.Row(0); !proto.Equal(got, want) {
		t.Fatalf("stored row was mutated: %v, want %v", got, want)
	}
	if got := base.ColumnBytes(); got[0].GetBytes() != 16 || got[5].GetColumn() != dataset.KeyCountry {
		t.Fatalf("column report was mutated: %v", got)
	}
}

func TestDictionaryCodeLimit(t *testing.T) {
	const capacity = 1 << 16
	rows := make(map[int64]*pb.Row, capacity+2)
	for i := range capacity + 2 {
		article := int64(i + 1)
		value := strconv.Itoa(i)
		if i == capacity+1 {
			value = "0" // Существующий код доступен и после переполнения.
		}
		rows[article] = &pb.Row{Article: article, Version: 1, Cells: []*pb.Cell{{
			Status: pb.CellStatus_CELL_STATUS_PRESENT, StrValue: value,
		}}}
	}
	base, err := New(testKeys()[:1], rows)
	if err != nil {
		t.Fatal(err)
	}
	if got := base.Cell(capacity-1, 0); got.StrValue != "65535" {
		t.Fatalf("last code: %v", got)
	}
	if got := base.Cell(capacity, 0); got.Status != pb.CellStatus_CELL_STATUS_UNPARSED {
		t.Fatalf("new value after overflow: %v", got)
	}
	if got := base.Cell(capacity+1, 0); got.StrValue != "0" {
		t.Fatalf("existing code after overflow: %v", got)
	}
}
