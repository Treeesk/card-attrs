package query

import (
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	corev1 "example.com/card-attrs/proto/core/v1"
)

type testReader []*corev1.Row

func (r testReader) Find(article int64) (int, bool) {
	for i, row := range r {
		if row.GetArticle() == article {
			return i, true
		}
	}
	return 0, false
}

func (r testReader) Row(i int) *corev1.Row { return r[i] }

func (r testReader) Cell(i, key int) *corev1.Cell { return r[i].GetCells()[key] }

func (r testReader) Deleted(i int) bool { return r[i].GetDeleted() }

func TestLookupEncodings(t *testing.T) {
	t.Parallel()

	const present = corev1.CellStatus_CELL_STATUS_PRESENT
	keys := []*corev1.Key{
		{Name: "country", Type: corev1.KeyType_KEY_TYPE_STRING, Encoding: corev1.Encoding_ENCODING_DICT},
		{Name: "items_in_pack", Type: corev1.KeyType_KEY_TYPE_INT, Encoding: corev1.Encoding_ENCODING_NUM},
		{Name: "weight_kg", Type: corev1.KeyType_KEY_TYPE_FLOAT, Encoding: corev1.Encoding_ENCODING_NUM},
		{Name: "certificate_code", Type: corev1.KeyType_KEY_TYPE_STRING, Encoding: corev1.Encoding_ENCODING_SPARSE},
	}
	unparsed := &corev1.Cell{Status: corev1.CellStatus_CELL_STATUS_UNPARSED}
	reader := testReader{
		{Article: 10, Cells: []*corev1.Cell{
			{Status: present}, {Status: present}, {Status: present, FloatValue: 18.4}, {Status: present},
		}},
		{Article: 20, Cells: make([]*corev1.Cell, len(keys))},
		{Article: 30, Cells: []*corev1.Cell{unparsed, unparsed, unparsed, unparsed}},
		{Article: 40, Deleted: true},
		{Article: 50, Cells: []*corev1.Cell{
			{Status: present}, {Status: present, IntValue: 42}, {Status: present}, {Status: present, StrValue: "ABC"},
		}},
		{Article: 60, Cells: []*corev1.Cell{
			{Status: present, StrValue: "Россия"}, nil, nil, nil,
		}},
	}

	req := &corev1.LookupRequest{Articles: []int64{10, 70, 30, 40, 50, 20, 60}, Keys: []uint32{3, 0, 2, 1}}
	got, err := Lookup(reader, keys, req)
	if err != nil {
		t.Fatal(err)
	}
	want := &corev1.LookupResponse{
		NotFound: []uint32{1, 3},
		Columns: []*corev1.Column{
			{Enc: &corev1.Column_Sparse{Sparse: &corev1.SparseColumn{
				Present: []uint32{0, 4}, Value: []string{"", "ABC"}, Unparsed: []uint32{2},
			}}},
			{Enc: &corev1.Column_Dict{Dict: &corev1.DictColumn{
				Dict: []string{"", "Россия"}, Idx: []int32{0, -1, -2, -1, 0, -1, 1},
			}}},
			{Enc: &corev1.Column_Num{Num: &corev1.NumColumn{
				Val: []float64{18.4, 0, 0, 0, 0, 0, 0}, Valid: []bool{true, false, false, false, true, false, false},
				Unparsed: []uint32{2},
			}}},
			{Enc: &corev1.Column_Num{Num: &corev1.NumColumn{
				Val: []float64{0, 0, 0, 0, 42, 0, 0}, Valid: []bool{true, false, false, false, true, false, false},
				Unparsed: []uint32{2},
			}}},
		},
	}
	if !proto.Equal(got, want) {
		t.Fatalf("Lookup() = %v, want %v", got, want)
	}
}

func TestLookupAllMissing(t *testing.T) {
	t.Parallel()

	keys := []*corev1.Key{
		{Name: "country", Type: corev1.KeyType_KEY_TYPE_STRING, Encoding: corev1.Encoding_ENCODING_DICT},
	}
	got, err := Lookup(testReader(nil), keys, &corev1.LookupRequest{Articles: []int64{42, 17}, Keys: []uint32{0}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.GetNotFound(), []uint32{0, 1}) || len(got.GetColumns()) != 1 {
		t.Fatalf("Lookup() = %v, want positions 0 and 1 missing and one column", got)
	}
	d := got.GetColumns()[0].GetDict()
	if len(d.GetDict()) != 0 || !slices.Equal(d.GetIdx(), []int32{-1, -1}) {
		t.Fatalf("dict = %v, want an empty dictionary with two absent cells", d)
	}
}

func TestLookupUnknownKey(t *testing.T) {
	t.Parallel()

	_, err := Lookup(testReader(nil), nil, &corev1.LookupRequest{Keys: []uint32{0}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Lookup() error = %v, want InvalidArgument", err)
	}
}

func TestState(t *testing.T) {
	t.Parallel()

	cells := []*corev1.Cell{
		{Status: corev1.CellStatus_CELL_STATUS_PRESENT},
		{Status: corev1.CellStatus_CELL_STATUS_UNPARSED},
		{Status: corev1.CellStatus_CELL_STATUS_ABSENT},
	}
	reader := testReader{
		{Article: 10, Version: 7, UpdatedAtUnixNano: 12345, Cells: cells},
		{Article: 20, Version: 8, Deleted: true},
	}

	want := &corev1.StateResponse{
		Found: true, Version: 7, UpdatedAtUnixNano: 12345, Source: corev1.Source_SOURCE_BASE, Cells: cells,
	}
	if got := State(reader, 10); !proto.Equal(got, want) {
		t.Fatalf("State(10) = %v, want %v", got, want)
	}
	for _, missing := range []int64{20, 30} {
		if got := State(reader, missing); got.GetFound() {
			t.Errorf("State(%d) = %v, want Found false", missing, got)
		}
	}
}
