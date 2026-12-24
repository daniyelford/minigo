package storage

import (
	"strings"
	"unicode/utf8"
)

// ValidateKey validates a storage object key.
func ValidateKey(key string) error {
	if key == "" || len(key) > 1024 {
		return ErrInvalidKey
	}

	if !utf8.ValidString(key) {
		return ErrInvalidKey
	}

	if strings.ContainsRune(key, 0) {
		return ErrInvalidKey
	}

	// Object keys are relative identifiers, not filesystem paths.
	if strings.HasPrefix(key, "/") || strings.ContainsRune(key, '\\') {
		return ErrInvalidKey
	}

	// Reject path traversal segments while preserving normal hierarchy.
	for _, segment := range strings.Split(key, "/") {
		if segment == "." || segment == ".." {
			return ErrInvalidKey
		}
	}

	return nil
}
