// Package query кодирует ответы Lookup и State из одного представления базы.
package query

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1 "example.com/card-attrs/proto/core/v1"
)

// Reader даёт доступ к строкам неизменяемой базы. Find находит и удалённые строки.
type Reader interface {
	Find(article int64) (int, bool)
	Row(i int) *corev1.Row
	Cell(i, key int) *corev1.Cell
	Deleted(i int) bool
}

// Lookup кодирует по одной колонке на каждый номер ключа в порядке запроса.
func Lookup(base Reader, keys []*corev1.Key, req *corev1.LookupRequest) (*corev1.LookupResponse, error) {
	for _, k := range req.GetKeys() {
		if uint64(k) >= uint64(len(keys)) {
			return nil, status.Errorf(codes.InvalidArgument, "key index %d is out of catalog of %d keys", k, len(keys))
		}
	}

	articles := req.GetArticles()
	rows := make([]int, len(articles))
	out := &corev1.LookupResponse{Columns: make([]*corev1.Column, 0, len(req.GetKeys()))}
	for pos, article := range articles {
		row, ok := base.Find(article)
		if !ok || base.Deleted(row) {
			rows[pos] = -1
			out.NotFound = append(out.NotFound, uint32(pos))
			continue
		}
		rows[pos] = row
	}

	for _, k := range req.GetKeys() {
		cellAt := func(pos int) *corev1.Cell {
			if rows[pos] < 0 {
				return nil
			}
			return base.Cell(rows[pos], int(k))
		}

		key := keys[k]
		var column *corev1.Column
		switch key.GetEncoding() {
		case corev1.Encoding_ENCODING_DICT:
			column = &corev1.Column{Enc: &corev1.Column_Dict{Dict: dict(len(rows), cellAt)}}
		case corev1.Encoding_ENCODING_NUM:
			column = &corev1.Column{Enc: &corev1.Column_Num{Num: num(len(rows), key.GetType(), cellAt)}}
		case corev1.Encoding_ENCODING_SPARSE:
			column = &corev1.Column{Enc: &corev1.Column_Sparse{Sparse: sparse(len(rows), cellAt)}}
		default:
			return nil, status.Errorf(codes.Internal, "unsupported encoding %s for key %q", key.GetEncoding(), key.GetName())
		}
		out.Columns = append(out.Columns, column)
	}
	return out, nil
}

func dict(n int, cellAt func(int) *corev1.Cell) *corev1.DictColumn {
	out := &corev1.DictColumn{Idx: make([]int32, n)}
	index := make(map[string]int32)
	for pos := range n {
		cell := cellAt(pos)
		switch cell.GetStatus() {
		case corev1.CellStatus_CELL_STATUS_PRESENT:
			value := cell.GetStrValue()
			id, ok := index[value]
			if !ok {
				id = int32(len(out.Dict))
				index[value] = id
				out.Dict = append(out.Dict, value)
			}
			out.Idx[pos] = id
		case corev1.CellStatus_CELL_STATUS_UNPARSED:
			out.Idx[pos] = -2
		default:
			out.Idx[pos] = -1
		}
	}
	return out
}

func num(n int, keyType corev1.KeyType, cellAt func(int) *corev1.Cell) *corev1.NumColumn {
	out := &corev1.NumColumn{Val: make([]float64, n), Valid: make([]bool, n)}
	for pos := range n {
		cell := cellAt(pos)
		switch cell.GetStatus() {
		case corev1.CellStatus_CELL_STATUS_PRESENT:
			out.Valid[pos] = true
			if keyType == corev1.KeyType_KEY_TYPE_INT {
				out.Val[pos] = float64(cell.GetIntValue())
			} else {
				out.Val[pos] = cell.GetFloatValue()
			}
		case corev1.CellStatus_CELL_STATUS_UNPARSED:
			out.Unparsed = append(out.Unparsed, uint32(pos))
		}
	}
	return out
}

func sparse(n int, cellAt func(int) *corev1.Cell) *corev1.SparseColumn {
	out := &corev1.SparseColumn{}
	for pos := range n {
		cell := cellAt(pos)
		switch cell.GetStatus() {
		case corev1.CellStatus_CELL_STATUS_PRESENT:
			out.Present = append(out.Present, uint32(pos))
			out.Value = append(out.Value, cell.GetStrValue())
		case corev1.CellStatus_CELL_STATUS_UNPARSED:
			out.Unparsed = append(out.Unparsed, uint32(pos))
		}
	}
	return out
}

// State возвращает ячейки из базы в порядке ключей каталога.
func State(base Reader, article int64) *corev1.StateResponse {
	i, ok := base.Find(article)
	if !ok || base.Deleted(i) {
		return &corev1.StateResponse{}
	}
	row := base.Row(i)
	return &corev1.StateResponse{
		Found:             true,
		Version:           row.GetVersion(),
		UpdatedAtUnixNano: row.GetUpdatedAtUnixNano(),
		Source:            corev1.Source_SOURCE_BASE,
		Cells:             row.GetCells(),
	}
}
