package analytics

import (
	"context"
	"errors"
	"github.com/google/uuid"
	"pastebin/internal/models"
	"pastebin/internal/service"
	"testing"
	"time"
)

type fakeService struct {
	paste *models.Paste
	err   error
}

func (f fakeService) GetPaste(context.Context, string) (*models.Paste, error) { return f.paste, f.err }
func (f fakeService) CreatePaste(context.Context, *service.CreatePasteInput) (*models.Paste, error) {
	return nil, nil
}

type fakeSink struct {
	calls       int
	event       Event
	err         error
	hasDeadline bool
}

func (f *fakeSink) Record(ctx context.Context, e Event) error {
	f.calls++
	f.event = e
	_, f.hasDeadline = ctx.Deadline()
	return f.err
}

func TestUnavailableAnalyticsDoesNotHidePaste(t *testing.T) {
	paste := &models.Paste{ShortCode: "Abcd1234", Content: "hello"}
	sink := &fakeSink{err: errors.New("broker offline")}
	tracked := Track(fakeService{paste: paste}, sink, "kafka")
	got, err := tracked.GetPaste(context.Background(), paste.ShortCode)
	if err != nil || got != paste {
		t.Fatalf("paste must remain available: %v", err)
	}
	if sink.calls != 1 || !sink.hasDeadline {
		t.Fatal("one bounded submission expected")
	}
	if err := sink.event.Validate(); err != nil {
		t.Fatal(err)
	}
	if sink.event.ShortCode != paste.ShortCode {
		t.Fatal("wrong event key")
	}
}
func TestFailedGetDoesNotProduceView(t *testing.T) {
	expected := errors.New("missing paste")
	sink := &fakeSink{}
	_, err := Track(fakeService{err: expected}, sink, "kafka").GetPaste(context.Background(), "Abcd1234")
	if !errors.Is(err, expected) || sink.calls != 0 {
		t.Fatal("failed GET must not produce an event")
	}
}
func TestEventValidation(t *testing.T) {
	valid := Event{Version: 1, ID: uuid.NewString(), ShortCode: "Abcd1234", ViewedAt: time.Now()}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	invalid := []Event{valid, valid, valid, valid}
	invalid[0].ID = "bad"
	invalid[1].Version = 2
	invalid[2].ViewedAt = time.Time{}
	invalid[3].ShortCode = "a/bc1234"
	for i, e := range invalid {
		if e.Validate() == nil {
			t.Fatalf("accepted invalid case %d", i)
		}
	}
}
