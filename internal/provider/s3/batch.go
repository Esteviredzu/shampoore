package s3

import (
	"encoding/binary"
	"errors"
)

var (
	ErrBatchIncomplete = errors.New("incomplete batch")
	ErrBatchCorrupt    = errors.New("corrupt batch")
)

const MaxBatchMessageSize = 64 << 20

func ParseBatch(data []byte, maxMessage int) ([][]byte, error) {
	if len(data) == 0 {
		return nil, ErrBatchIncomplete
	}
	messages := make([][]byte, 0, 8)
	offset := 0
	for offset < len(data) {
		if offset+4 > len(data) {
			return nil, ErrBatchIncomplete
		}
		msgLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
		offset += 4
		if msgLen <= 0 {
			return nil, ErrBatchCorrupt
		}
		if maxMessage > 0 && msgLen > maxMessage {
			return nil, ErrBatchCorrupt
		}
		if offset+msgLen > len(data) {
			return nil, ErrBatchIncomplete
		}
		messages = append(messages, data[offset:offset+msgLen])
		offset += msgLen
	}
	if len(messages) == 0 {
		return nil, ErrBatchIncomplete
	}
	return messages, nil
}

func AppendBatchFrame(batch, msg []byte) []byte {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(msg)))
	batch = append(batch, hdr[:]...)
	return append(batch, msg...)
}
