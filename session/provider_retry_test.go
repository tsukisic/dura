package session_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tsukisic/gopi/session"
)

type vendorBackoff struct{}

func (vendorBackoff) Error() string { return "service busy" }

func (vendorBackoff) ModelRetryAdvice() (time.Duration, bool) { return 17 * time.Second, true }

func TestProviderRetryAdvice(t *testing.T) {
	c := session.NewControls(true)
	err := fmt.Errorf("third-party model: %w", vendorBackoff{})
	if delay, ok := c.ModelRetryDelay(1, err); !ok || delay != 17*time.Second {
		t.Fatalf("retry = %v after %v", ok, delay)
	}
	if _, ok := c.ModelRetryDelay(1, errors.Join(err, context.Canceled)); ok {
		t.Fatal("retry after caller canceled")
	}
}
