package store

import (
	"fmt"
	"slices"

	pb "example.com/card-attrs/proto/core/v1"
)

// Base хранит неизменяемые колонки с общим отсортированным индексом артикулов.
type Base struct {
	articles []int64
	versions []int64
	updated  []int64
	deleted  []byte
	columns  []column
	live     int64
}

// New строит базу из последних строк артикулов, включая отметки об удалении.
func New(keys []*pb.Key, rows map[int64]*pb.Row) (*Base, error) {
	n := len(rows)
	b := &Base{
		articles: make([]int64, 0, n),
		versions: make([]int64, n),
		updated:  make([]int64, n),
		deleted:  make([]byte, (n+7)/8),
		columns:  make([]column, len(keys)),
	}
	for article, row := range rows {
		if row == nil || row.GetArticle() != article {
			return nil, fmt.Errorf("invalid row for article %d", article)
		}
		if !row.GetDeleted() && len(row.GetCells()) > len(keys) {
			return nil, fmt.Errorf("article %d has %d cells for %d keys", article, len(row.GetCells()), len(keys))
		}
		b.articles = append(b.articles, article)
	}
	slices.Sort(b.articles)
	for i, article := range b.articles {
		row := rows[article]
		b.versions[i] = row.GetVersion()
		b.updated[i] = row.GetUpdatedAtUnixNano()
		if row.GetDeleted() {
			b.deleted[i/8] |= 1 << (i % 8)
		} else {
			b.live++
		}
	}
	for i, key := range keys {
		c, err := buildColumn(key, i, b.articles, rows)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", key.GetName(), err)
		}
		b.columns[i] = c
	}
	return b, nil
}

// Len включает удалённые строки, Live учитывает только видимые строки.
func (b *Base) Len() int    { return len(b.articles) }
func (b *Base) Live() int64 { return b.live }

// Find ищет позицию артикула, включая отметки об удалении.
func (b *Base) Find(article int64) (int, bool) {
	return slices.BinarySearch(b.articles, article)
}

func (b *Base) Deleted(i int) bool {
	return b.deleted[i/8]&(1<<(i%8)) != 0
}

// Cell возвращает независимую ячейку по индексу строки и ключа.
func (b *Base) Cell(i, key int) *pb.Cell {
	return b.columns[key].cell(i)
}

// Row собирает строку для State или снапшота. Для удалённой строки ячейки опущены.
func (b *Base) Row(i int) *pb.Row {
	r := &pb.Row{
		Article:           b.articles[i],
		Version:           b.versions[i],
		UpdatedAtUnixNano: b.updated[i],
		Deleted:           b.Deleted(i),
	}
	if !r.GetDeleted() {
		r.Cells = make([]*pb.Cell, len(b.columns))
		for k := range r.Cells {
			r.Cells[k] = b.Cell(i, k)
		}
	}
	return r
}

// ColumnBytes считает байты массивов, словарей и арен, как описано в ADR-0003.
func (b *Base) ColumnBytes() []*pb.ColumnBytes {
	var statusBytes int64
	for i := range b.columns {
		statusBytes += int64(len(b.columns[i].statuses))
	}
	res := make([]*pb.ColumnBytes, 0, 5+len(b.columns))
	res = append(res,
		&pb.ColumnBytes{Column: "index", Bytes: int64(len(b.articles)) * 8},
		&pb.ColumnBytes{Column: "version", Bytes: int64(len(b.versions)) * 8},
		&pb.ColumnBytes{Column: "updated_at", Bytes: int64(len(b.updated)) * 8},
		&pb.ColumnBytes{Column: "deleted", Bytes: int64(len(b.deleted))},
		&pb.ColumnBytes{Column: "status", Bytes: statusBytes},
	)
	for i := range b.columns {
		c := &b.columns[i]
		res = append(res, &pb.ColumnBytes{Column: c.name, Bytes: c.valueBytes()})
	}
	return res
}
