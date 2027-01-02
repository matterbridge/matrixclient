package matrixclient

import (
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"

	"maunium.net/go/mautrix/id"
)

const (
	redactLevelOff     int32 = 0
	redactLevelContent int32 = 1
	redactLevelUsers   int32 = 2
	redactLevelAll     int32 = 3

	redactedMarker = "[redacted]"
)

func parseRedactLogLevel(level string) (int32, bool) {
	norm := strings.ToLower(strings.TrimSpace(level))
	switch norm {
	case "", "off":
		return redactLevelOff, true
	case "content":
		return redactLevelContent, true
	case "users":
		return redactLevelUsers, true
	case "all":
		return redactLevelAll, true
	}

	if len(norm) >= 4 {
		b, err := strconv.ParseBool(norm)
		if err == nil {
			if b {
				return redactLevelContent, true
			}

			return redactLevelOff, true
		}
	}

	// Fail safe to strictest level so a typo never leaks more than intended.
	return redactLevelAll, false
}

func redactLevelFromAtomic(a *atomic.Int32) int32 {
	if a == nil {
		return redactLevelOff
	}

	return a.Load()
}

func redactPayloadBytes(n int) string {
	if n < 0 {
		n = 0
	}

	return "[redacted, " + strconv.Itoa(n) + "B]"
}

func sanitizeURLString(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		if idx := strings.IndexAny(raw, "?#"); idx >= 0 {
			return raw[:idx]
		}

		return raw
	}

	u.RawQuery = ""
	u.Fragment = ""

	return u.String()
}

func sanitizeRequestError(err error) error {
	if err == nil {
		return nil
	}

	urlErr, ok := errors.AsType[*url.Error](err)
	if !ok || urlErr == nil {
		return err
	}

	cleanURL := sanitizeURLString(urlErr.URL)
	if cleanURL == urlErr.URL {
		return err
	}

	cp := *urlErr
	cp.URL = cleanURL

	return &cp
}

func redactErrValue(level int32, err error) error {
	if err == nil {
		return nil
	}

	if level >= redactLevelContent {
		return errors.New(redactPayloadBytes(len(err.Error())))
	}

	return sanitizeRequestError(err)
}

// redactMatrixAPIPath sanitizes sensitive Matrix REST path segments while
// preserving opaque room/event IDs and endpoint structure:
//   - >= content: /media/.../download/<hs>/<fileID>
//   - >= users:   /profile/<mxid>/..., /presence/<mxid>/..., /user/<mxid>/..., /typing/<mxid>
//   - >= all:     /join/<roomIDOrAlias>
func redactMatrixAPIPath(level int32, path string) string {
	if level < redactLevelContent || path == "" {
		return path
	}

	if strings.Contains(path, "/media/") {
		if idx := strings.Index(path, "/download/"); idx >= 0 {
			path = path[:idx+len("/download/")] + redactedMarker
		}
	}

	if level >= redactLevelUsers {
		for _, marker := range [...]string{"/profile/", "/presence/", "/user/", "/typing/"} {
			if idx := strings.Index(path, marker); idx >= 0 {
				path = redactPathSegmentAfter(path, idx+len(marker))
			}
		}
	}

	if level >= redactLevelAll {
		if idx := strings.Index(path, "/join/"); idx >= 0 {
			path = redactPathSegmentAfter(path, idx+len("/join/"))
		}
	}

	return path
}

func redactPathSegmentAfter(path string, start int) string {
	if start >= len(path) {
		return path
	}

	end := strings.IndexByte(path[start:], '/')
	if end < 0 {
		return path[:start] + redactedMarker
	}

	return path[:start] + redactedMarker + path[start+end:]
}

func (c *Client) redactLevel() int32 {
	if c == nil {
		return redactLevelOff
	}

	return c.redactLogs.Load()
}

func (c *Client) redactUser(s string) string {
	if c.redactLevel() < redactLevelUsers || s == "" {
		return s
	}

	return redactedMarker
}

func (c *Client) redactErr(err error) error {
	return redactErrValue(c.redactLevel(), err)
}

// redactRoomDisplayNameLocked returns a log-safe room label when both c's lock
// and ch's lock are already held by the caller.
func (c *Client) redactRoomDisplayNameLocked(roomID id.RoomID, ch *Channel) string {
	level := c.redactLevel()
	if level >= redactLevelAll {
		return redactedMarker
	}

	if level >= redactLevelUsers {
		isDM := len(c.dmChannels[roomID]) > 0
		isUnnamed := ch == nil || (ch.Name == "" && ch.Alias == "")

		if isDM || isUnnamed {
			return redactedMarker
		}
	}

	return c.displayNameLocked(roomID, ch)
}

// redactRoomLabel returns a log-safe room label for roomID without leaking
// DM/member display names at "users" or any room names/aliases at "all".
func (c *Client) redactRoomLabel(roomID id.RoomID) string {
	level := c.redactLevel()
	if level >= redactLevelAll {
		return redactedMarker
	}

	if level >= redactLevelUsers {
		c.RLock()
		isDM := len(c.dmChannels[roomID]) > 0
		ch := c.channels[roomID]

		isUnnamed := ch == nil
		if ch != nil {
			ch.RLock()
			isUnnamed = ch.Name == "" && ch.Alias == ""
			ch.RUnlock()
		}

		c.RUnlock()

		if isDM || isUnnamed {
			return redactedMarker
		}
	}

	return c.roomLabel(roomID)
}

// SetRedactMessageLogs configures sensitive log redaction ("off", "content",
// "users", "all"; boolean aliases "false"/"true" are also accepted). Invalid
// non-empty values log a warning and fail safe to "all".
func (c *Client) SetRedactMessageLogs(level string) {
	if c == nil {
		return
	}

	parsed, ok := parseRedactLogLevel(level)
	c.redactLogs.Store(parsed)

	if !ok && c.logger != nil {
		c.logger.Warnf("Failed to parse specified redact-message-logs level '%s': defaulting to 'all'", level)
	}
}
