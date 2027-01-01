package store

import (
	"fmt"
	"math"
	"strings"
	"unsafe"

	pb "example.com/card-attrs/proto/core/v1"
)

// Статусы упакованы по два бита на ячейку. Колонка выделяет только массивы своей кодировки.
type column struct {
	name     string
	statuses []byte
	codes    []uint16
	dict     []string
	ints     []int32
	floats   []float64
	offsets  []uint32
	arena    string
}

func buildColumn(key *pb.Key, keyIndex int, articles []int64, rows map[int64]*pb.Row) (column, error) {
	n := len(articles)
	c := column{name: key.GetName(), statuses: make([]byte, (n+3)/4)}
	var codes map[string]uint16
	var arena []byte
	switch {
	case key.GetType() == pb.KeyType_KEY_TYPE_STRING && key.GetEncoding() == pb.Encoding_ENCODING_DICT:
		c.codes = make([]uint16, n)
		codes = make(map[string]uint16)
	case key.GetType() == pb.KeyType_KEY_TYPE_STRING && key.GetEncoding() == pb.Encoding_ENCODING_SPARSE:
		c.offsets = make([]uint32, n+1)
	case key.GetType() == pb.KeyType_KEY_TYPE_INT && key.GetEncoding() == pb.Encoding_ENCODING_NUM:
		c.ints = make([]int32, n)
	case key.GetType() == pb.KeyType_KEY_TYPE_FLOAT && key.GetEncoding() == pb.Encoding_ENCODING_NUM:
		c.floats = make([]float64, n)
	default:
		return column{}, fmt.Errorf("unsupported type %s with encoding %s", key.GetType(), key.GetEncoding())
	}

	for i, article := range articles {
		row := rows[article]
		var cell *pb.Cell
		if !row.GetDeleted() && keyIndex < len(row.GetCells()) {
			cell = row.GetCells()[keyIndex]
		}
		status := cell.GetStatus()
		switch status {
		case pb.CellStatus_CELL_STATUS_ABSENT, pb.CellStatus_CELL_STATUS_UNPARSED:
		case pb.CellStatus_CELL_STATUS_PRESENT:
			switch {
			case c.codes != nil:
				value := cell.GetStrValue()
				code, found := codes[value]
				if !found {
					if len(c.dict) > math.MaxUint16 {
						status = pb.CellStatus_CELL_STATUS_UNPARSED
						break
					}
					code = uint16(len(c.dict))
					codes[value] = code
					c.dict = append(c.dict, strings.Clone(value))
				}
				c.codes[i] = code
			case c.offsets != nil:
				value := cell.GetStrValue()
				if uint64(len(arena))+uint64(len(value)) > math.MaxUint32 {
					return column{}, fmt.Errorf("string data exceeds %d bytes", uint64(math.MaxUint32))
				}
				arena = append(arena, value...)
			case c.ints != nil:
				c.ints[i] = cell.GetIntValue()
			case c.floats != nil:
				c.floats[i] = cell.GetFloatValue()
			}
		default:
			return column{}, fmt.Errorf("article %d has invalid status %d", article, status)
		}
		c.statuses[i/4] |= byte(status) << (2 * (i % 4))
		if c.offsets != nil {
			c.offsets[i+1] = uint32(len(arena))
		}
	}
	if cap(c.dict) != len(c.dict) {
		dict := make([]string, len(c.dict))
		copy(dict, c.dict)
		c.dict = dict
	}
	c.arena = string(arena)
	return c, nil
}

func (c *column) cell(i int) *pb.Cell {
	status := pb.CellStatus((c.statuses[i/4] >> (2 * (i % 4))) & 3)
	cell := &pb.Cell{Status: status}
	if status == pb.CellStatus_CELL_STATUS_PRESENT {
		switch {
		case c.codes != nil:
			cell.StrValue = c.dict[c.codes[i]]
		case c.offsets != nil:
			cell.StrValue = c.arena[c.offsets[i]:c.offsets[i+1]]
		case c.ints != nil:
			cell.IntValue = c.ints[i]
		case c.floats != nil:
			cell.FloatValue = c.floats[i]
		}
	}
	return cell
}

func (c *column) valueBytes() int64 {
	total := int64(len(c.codes))*2 + int64(len(c.dict))*int64(unsafe.Sizeof("")) +
		int64(len(c.offsets))*4 + int64(len(c.ints))*4 + int64(len(c.floats))*8 +
		int64(len(c.arena))
	for _, value := range c.dict {
		total += int64(len(value))
	}
	return total
}
