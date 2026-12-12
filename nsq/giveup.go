package nsq

import (
	"fmt"
	"log/slog"

	nsqio "github.com/nsqio/go-nsq"
)

// withGiveUp applies Topology.MaxAttempts in place of the driver, which would
// finish (delete) a message past the limit whether or not anyone kept it.
func withGiveUp(topo Topology, next nsqio.Handler) nsqio.Handler {
	return nsqio.HandlerFunc(func(m *nsqio.Message) error {
		if topo.MaxAttempts == 0 || m.Attempts <= topo.MaxAttempts {
			return next.HandleMessage(m)
		}
		switch {
		case topo.OnGiveUp != nil:
			if err := topo.OnGiveUp(m); err != nil {
				return fmt.Errorf("nsq: give up on message %s: %w", m.ID[:], err)
			}
			return nil
		case topo.DiscardOnGiveUp:
			if l, ok := next.(nsqio.FailedMessageLogger); ok {
				l.LogFailedMessage(m)
			}
			slog.Warn("nsq: discarding message past MaxAttempts",
				"topic", topo.Topic, "channel", topo.Channel, "id", string(m.ID[:]), "attempts", m.Attempts)
			return nil
		default:
			slog.Warn("nsq: message past MaxAttempts and no OnGiveUp, still retrying",
				"topic", topo.Topic, "channel", topo.Channel, "id", string(m.ID[:]), "attempts", m.Attempts)
			return next.HandleMessage(m)
		}
	})
}
