package conversation

import (
	"context"
	"errors"
	"time"
)

// Settings are the owner's pair guards, edited in the V1 web settings. Every
// value is read when it is applied, so a change affects running pairs too.
// They are technical guards only: none of them pauses the pair or waits for
// the user.
type Settings struct {
	Revision int64 `bson:"revision" json:"revision"`
	// IdleSeconds stops a participant's process after this much inactivity;
	// 0 stops it at the first safe moment. Stored minutes of an
	// earlier release are converted once (store migration).
	IdleSeconds int `bson:"idle_seconds" json:"idle_seconds"`
	// MaxMessageChars bounds one agent-to-agent message.
	MaxMessageChars int `bson:"max_message_chars" json:"max_message_chars"`
	// QueueLimit bounds the partner messages accepted for an agent that takes
	// no input now (it starts, resumes or ends), counted over all of its
	// unconfirmed messages, and the messages of one agent held back by
	// MessagesPerMinute. The inbox bound (20) holds beside it.
	QueueLimit int `bson:"queue_limit" json:"queue_limit"`
	// MessagesPerMinute bounds how many messages of one agent V1 hands to its
	// peer per minute; the rest wait and are delivered once the window frees.
	MessagesPerMinute int `bson:"messages_per_minute" json:"messages_per_minute"`
}

// maxQueueLimit is the largest queue_limit an owner can set.
const maxQueueLimit = 100

func DefaultSettings() Settings {
	return Settings{IdleSeconds: DefaultIdleSeconds, MaxMessageChars: 20_000, QueueLimit: 10, MessagesPerMinute: 10}
}

// SettingsLimit is the accepted range of one setting, for forms.
type SettingsLimit struct {
	Min int `json:"min"`
	Max int `json:"max"`
}

func SettingsLimits() map[string]SettingsLimit {
	return map[string]SettingsLimit{
		"idle_seconds": {0, MaxIdleSeconds}, "max_message_chars": {100, MaxMessageCharsCeiling},
		"queue_limit": {1, maxQueueLimit}, "messages_per_minute": {1, 120},
	}
}

func (s Settings) Valid() bool {
	return s.IdleSeconds >= 0 && s.IdleSeconds <= MaxIdleSeconds &&
		s.MaxMessageChars >= 100 && s.MaxMessageChars <= MaxMessageCharsCeiling &&
		s.QueueLimit >= 1 && s.QueueLimit <= maxQueueLimit &&
		s.MessagesPerMinute >= 1 && s.MessagesPerMinute <= 120
}

func (s Settings) idle() time.Duration { return time.Duration(s.IdleSeconds) * time.Second }

// The idle time defaults to 15 minutes and can be at most a day.
const (
	DefaultIdleSeconds = 900
	MaxIdleSeconds     = 86_400
)

var ErrSettingsConflict = errors.New("pair settings revision conflict")

type SettingsRepository interface {
	// LoadSettings returns the defaults with revision 0 when nothing is stored.
	LoadSettings(context.Context, string) (Settings, error)
	// SaveSettings stores s when the current revision is expected.
	SaveSettings(context.Context, string, Settings, int64) (Settings, error)
}

// MaxMessageCharsCeiling keeps any configured limit inside the runtime pair
// channel's 96 KiB request bound even for four-byte UTF-8 text.
const MaxMessageCharsCeiling = 24_000
