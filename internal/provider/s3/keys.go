package s3

import (
	"fmt"
	"strconv"
	"strings"
)

func defaultKeyLayout(prefix string, seq, rnd uint64) string {
	var b strings.Builder
	b.Grow(len(prefix) + 32)
	b.WriteString(prefix)
	b.WriteString("msg_")
	b.WriteString(strconv.FormatUint(seq, 10))
	b.WriteByte('_')
	b.WriteString(strconv.FormatUint(rnd, 10))
	return b.String()
}

func SegmentKeyLayout(prefix string, seq, rnd uint64) string {
	var b strings.Builder
	b.Grow(len(prefix) + 48)
	b.WriteString(prefix)
	b.WriteString("media/")
	b.WriteString(strconv.FormatUint(seq/1e9, 10))
	b.WriteByte('/')
	b.WriteString(strconv.FormatUint((seq/1e7)%100, 10))
	b.WriteByte('/')
	b.WriteString(strconv.FormatUint((seq/1e5)%100, 10))
	b.WriteByte('/')
	b.WriteString(strconv.FormatUint(seq, 10))
	b.WriteByte('-')
	b.WriteString(strconv.FormatUint(rnd, 10))
	b.WriteString(".bin")
	return b.String()
}

const seqKeyDigits = 19

const seqKeyMax = uint64(9999999999999999999)

func SeqKeyLayout(prefix string, seq uint64) string {
	var b strings.Builder
	b.Grow(len(prefix) + 4 + seqKeyDigits)
	b.WriteString(prefix)
	b.WriteString("msg_")
	digits := strconv.FormatUint(seq, 10)
	for i := len(digits); i < seqKeyDigits; i++ {
		b.WriteByte('0')
	}
	b.WriteString(digits)
	return b.String()
}

func ParseSeqKey(prefix, key string) (uint64, bool) {
	if !strings.HasPrefix(key, prefix) {
		return 0, false
	}
	rest := key[len(prefix):]
	if len(rest) != len("msg_")+seqKeyDigits || !strings.HasPrefix(rest, "msg_") {
		return 0, false
	}
	seq, err := strconv.ParseUint(rest[len("msg_"):], 10, 64)
	if err != nil {
		return 0, false
	}
	return seq, true
}

func parseLegacySeqKey(prefix, key string) (uint64, bool) {
	if !strings.HasPrefix(key, prefix) {
		return 0, false
	}
	rest := key[len(prefix):]
	if !strings.HasPrefix(rest, "msg_") {
		return 0, false
	}
	rest = rest[len("msg_"):]
	underscore := strings.IndexByte(rest, '_')
	if underscore <= 0 {
		return 0, false
	}
	seq, err := strconv.ParseUint(rest[:underscore], 10, 64)
	if err != nil {
		return 0, false
	}
	return seq, true
}

func NamespaceRoot(tunnelID string) string {
	ns := strings.Trim(strings.TrimSpace(tunnelID), "/")
	if ns == "" {
		ns = "default"
	}
	return ns + "/"
}

func UserPrefix(tunnelID, userID string) string {
	return NamespaceRoot(tunnelID) + "users/" + userID + "/"
}

func BuildPrefixes(tunnelID, userID, role string) (writePrefix, readPrefix string) {
	base := NamespaceRoot(tunnelID)
	if userID != "" {
		base += "users/" + userID + "/"
	}
	writePrefix = base + "c2s/"
	readPrefix = base + "s2c/"
	if role == "server" {
		writePrefix, readPrefix = readPrefix, writePrefix
	}
	return writePrefix, readPrefix
}

func ParseUserFromKey(key string) (string, bool) {
	var rest string
	if strings.HasPrefix(key, "users/") {
		rest = strings.TrimPrefix(key, "users/")
	} else {
		slash := strings.Index(key, "/users/")
		if slash < 0 {
			return "", false
		}
		rest = key[slash+len("/users/"):]
	}
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return "", false
	}
	return rest[:slash], true
}

func SanitizeUserID(userID string) (string, error) {
	id := strings.TrimSpace(userID)
	if id == "" {
		return "", nil
	}
	if len(id) > 64 {
		return "", fmt.Errorf("user_id is too long (%d > 64)", len(id))
	}
	if id == "." || id == ".." {
		return "", fmt.Errorf("invalid user_id %q", id)
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '-', r == '_', r == '.':
		default:
			return "", fmt.Errorf("user_id contains invalid character %q", r)
		}
	}
	return id, nil
}
