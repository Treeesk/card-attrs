package server

import (
	"fmt"
	"hash/crc32"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "example.com/card-attrs/proto/core/v1"
)

func sameCatalog(a, b []*pb.Key) bool {
	return slices.EqualFunc(a, b, func(x, y *pb.Key) bool {
		return x.GetName() == y.GetName() && x.GetType() == y.GetType() && x.GetEncoding() == y.GetEncoding()
	})
}

// Формат строки и порядок ключей зафиксированы в core.proto.
func schemaHash(keys []*pb.Key) (string, error) {
	if len(keys) == 0 {
		return "", status.Error(codes.InvalidArgument, "empty catalog")
	}
	var b strings.Builder
	b.WriteString("format=1")
	seen := make(map[string]bool, len(keys))
	for _, k := range keys {
		name := k.GetName()
		if name == "" || seen[name] {
			return "", status.Errorf(codes.InvalidArgument, "empty or duplicate key %q", name)
		}
		seen[name] = true
		var descriptor string
		switch {
		case k.Type == pb.KeyType_KEY_TYPE_STRING && k.Encoding == pb.Encoding_ENCODING_DICT:
			descriptor = "string:dict"
		case k.Type == pb.KeyType_KEY_TYPE_STRING && k.Encoding == pb.Encoding_ENCODING_SPARSE:
			descriptor = "string:sparse"
		case k.Type == pb.KeyType_KEY_TYPE_INT && k.Encoding == pb.Encoding_ENCODING_NUM:
			descriptor = "int:num"
		case k.Type == pb.KeyType_KEY_TYPE_FLOAT && k.Encoding == pb.Encoding_ENCODING_NUM:
			descriptor = "float:num"
		default:
			return "", status.Errorf(codes.InvalidArgument, "unsupported type or encoding for %q", name)
		}
		fmt.Fprintf(&b, ";%s:%s", name, descriptor)
	}
	return fmt.Sprintf("%08x", crc32.ChecksumIEEE([]byte(b.String()))), nil
}
