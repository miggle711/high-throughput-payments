package kafka

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// fakeReader mimics the real reader: each fetch advances, committed or not.
type fakeReader struct {
	msgs      []kafka.Message
	next      int
	committed []int64
	done      context.CancelFunc
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	if r.next == len(r.msgs) {
		r.done()
		return kafka.Message{}, context.Canceled
	}
	r.next++
	return r.msgs[r.next-1], nil
}

func (r *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	for _, m := range msgs {
		r.committed = append(r.committed, m.Offset)
	}
	return nil
}

func (r *fakeReader) Close() error { return nil }

type fakeWriter struct {
	failures int
	written  []kafka.Message
}

func (w *fakeWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	if w.failures > 0 {
		w.failures--
		return errors.New("broker unavailable")
	}
	w.written = append(w.written, msgs...)
	return nil
}

func (w *fakeWriter) Close() error { return nil }

func run(t *testing.T, w *fakeWriter, handler Handler) *fakeReader {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	r := &fakeReader{msgs: []kafka.Message{{Offset: 0, Value: []byte("a")}, {Offset: 1, Value: []byte("b")}}, done: cancel}
	c := &Consumer{reader: r, deadLetter: w, handler: handler, backoff: time.Millisecond}
	c.Run(ctx)
	return r
}

func TestRun_RetriesFailedMessageBeforeMovingOn(t *testing.T) {
	var handled []int64
	r := run(t, &fakeWriter{}, func(_ context.Context, m kafka.Message) error {
		handled = append(handled, m.Offset)
		if len(handled) < 3 {
			return errors.New("transient")
		}
		return nil
	})

	if want := []int64{0, 0, 0, 1}; !slices.Equal(handled, want) {
		t.Errorf("handled = %v, want %v", handled, want)
	}
	if want := []int64{0, 1}; !slices.Equal(r.committed, want) {
		t.Errorf("committed = %v, want %v", r.committed, want)
	}
}

func TestRun_DeadLettersPermanentError(t *testing.T) {
	w := &fakeWriter{failures: 1} // the first dead letter write fails and must be retried
	r := run(t, w, func(_ context.Context, m kafka.Message) error {
		if m.Offset == 0 {
			return Permanent(errors.New("bad payload"))
		}
		return nil
	})

	if len(w.written) != 1 || string(w.written[0].Value) != "a" {
		t.Errorf("dead lettered = %v, want only message a", w.written)
	}
	if want := []int64{0, 1}; !slices.Equal(r.committed, want) {
		t.Errorf("committed = %v, want %v", r.committed, want)
	}
}

func TestRun_ShutdownDuringRetryDoesNotCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &fakeReader{msgs: []kafka.Message{{Offset: 0}}, done: cancel}
	c := &Consumer{reader: r, deadLetter: &fakeWriter{}, backoff: time.Hour, handler: func(context.Context, kafka.Message) error {
		cancel()
		return errors.New("transient")
	}}
	c.Run(ctx)

	if len(r.committed) != 0 {
		t.Errorf("committed = %v, want none", r.committed)
	}
}
