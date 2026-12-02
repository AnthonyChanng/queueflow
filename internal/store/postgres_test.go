package store_test

import (
	"context"
	"strings"
	"testing"

	"github.com/anthonychanng/queueflow/internal/store"
)

func TestOpenRejectsInvalidConfiguration(t *testing.T) {
	for _, input := range []string{"", "  ", "postgres://user:private-password@host:invalid/db"} {
		pool, err := store.Open(context.Background(), input)
		if pool != nil {
			pool.Close()
			t.Fatal("invalid configuration returned a pool")
		}
		if err == nil {
			t.Fatal("invalid configuration returned no error")
		}
		if strings.Contains(err.Error(), "private-password") {
			t.Fatal("configuration error exposed a password")
		}
	}
}
