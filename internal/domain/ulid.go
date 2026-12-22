package domain

import (
	"crypto/rand"
	"encoding/binary"
	"strings"
	"sync"
	"time"
)

const ulidAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

var ulidState = struct {
	sync.Mutex
	millis  int64
	entropy [10]byte
}{millis: -1}

func NewULID() string {
	return NewULIDAt(time.Now())
}

// NewULIDAt uses t as the ULID timestamp and increments the entropy for consecutive calls in the same millisecond.
func NewULIDAt(t time.Time) string {
	millis := t.UnixMilli()
	if millis < 0 || millis >= 1<<48 {
		panic("ULID timestamp outside the 48-bit range")
	}

	ulidState.Lock()
	defer ulidState.Unlock()
	if millis == ulidState.millis {
		for i := len(ulidState.entropy) - 1; i >= 0; i-- {
			ulidState.entropy[i]++
			if ulidState.entropy[i] != 0 {
				break
			}
			if i == 0 {
				panic("ULID entropy overflow in one millisecond")
			}
		}
	} else {
		rand.Read(ulidState.entropy[:])
		ulidState.millis = millis
	}

	hi := uint64(millis)<<16 | uint64(binary.BigEndian.Uint16(ulidState.entropy[:2]))
	lo := binary.BigEndian.Uint64(ulidState.entropy[2:])
	var id [26]byte
	for i := len(id) - 1; i >= 0; i-- {
		id[i] = ulidAlphabet[lo&31]
		lo = lo>>5 | hi<<59
		hi >>= 5
	}
	return string(id[:])
}

func IsValidULID(id string) bool {
	if len(id) != 26 || id[0] < '0' || id[0] > '7' {
		return false
	}
	for i := range len(id) {
		char := id[i]
		if char >= 'a' && char <= 'z' {
			char -= 'a' - 'A'
		}
		if strings.IndexByte(ulidAlphabet, char) < 0 {
			return false
		}
	}
	return true
}
