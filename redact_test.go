package matrixclient

import (
	"bytes"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"maunium.net/go/mautrix/id"

	"github.com/sirupsen/logrus"
)

func TestSetRedactMessageLogsParsing(t *testing.T) {
	var nilClient *Client
	nilClient.SetRedactMessageLogs("all")

	var buf bytes.Buffer

	rootLogger, _ := newLoggers()
	rootLogger.SetOutput(&buf)
	rootLogger.SetLevel(logrus.WarnLevel)

	c := &Client{
		rootLogger: rootLogger,
		logger:     rootLogger.WithFields(logrus.Fields{"prefix": logPrefix}),
	}

	cases := []struct {
		in      string
		want    int32
		wantWrn bool
	}{
		{"", redactLevelOff, false},
		{"off", redactLevelOff, false},
		{"false", redactLevelOff, false},
		{"content", redactLevelContent, false},
		{"true", redactLevelContent, false},
		{"users", redactLevelUsers, false},
		{"all", redactLevelAll, false},
		{"typo", redactLevelAll, true},
	}

	for _, tc := range cases {
		buf.Reset()
		c.SetRedactMessageLogs(tc.in)

		if got := c.redactLevel(); got != tc.want {
			t.Fatalf("SetRedactMessageLogs(%q) = %d, want %d", tc.in, got, tc.want)
		}

		hasWarn := strings.Contains(buf.String(), "Failed to parse specified redact-message-logs level")
		if hasWarn != tc.wantWrn {
			t.Fatalf("SetRedactMessageLogs(%q): warn=%v, want %v", tc.in, hasWarn, tc.wantWrn)
		}
	}
}

func TestWithRedactMessageLogsOption(t *testing.T) {
	var o options
	WithRedactMessageLogs("users")(&o)

	if o.redactLogs != "users" {
		t.Fatalf("WithRedactMessageLogs: got %q, want %q", o.redactLogs, "users")
	}
}

func TestRedactMatrixAPIPathAndTransportErrors(t *testing.T) {
	const (
		mediaID = "media-file-999"
		mxid    = "@alice:example.org"
		alias   = "#project-secret:example.org"
	)

	var apiBuf bytes.Buffer

	_, rootAPI := newLoggers()
	rootAPI.SetOutput(&apiBuf)
	rootAPI.SetLevel(logrus.WarnLevel)

	var redactLogs atomic.Int32

	rt := withRedactLogs(newAPILogTransport(matrixRoundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}), rootAPI.WithFields(logrus.Fields{"prefix": apiLogPrefix}), nil), &redactLogs)

	issue := func() string {
		apiBuf.Reset()

		paths := []string{
			"/_matrix/client/v1/media/download/example.org/" + mediaID,
			"/_matrix/client/v3/profile/" + mxid + "/displayname",
			"/_matrix/client/v3/join/" + url.PathEscape(alias),
		}
		for _, p := range paths {
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://matrix.example.org"+p, nil)
			resp, _ := rt.RoundTrip(req)

			if resp != nil && resp.Body != nil {
				resp.Body.Close()
			}
		}

		return apiBuf.String()
	}

	cases := []struct {
		level  int32
		want   []string
		forbid []string
	}{
		{redactLevelOff, []string{mediaID, mxid, alias}, nil},
		{redactLevelContent, []string{"/download/[redacted]", mxid, alias}, []string{mediaID}},
		{redactLevelUsers, []string{"/download/[redacted]", "/profile/[redacted]/displayname", alias}, []string{mediaID, mxid}},
		{redactLevelAll, []string{"/download/[redacted]", "/profile/[redacted]/displayname", "/join/[redacted]"}, []string{mediaID, mxid, alias}},
	}

	for _, tc := range cases {
		redactLogs.Store(tc.level)

		out := issue()
		for _, w := range tc.want {
			if !strings.Contains(out, w) {
				t.Fatalf("level %d missing %q:\n%s", tc.level, w, out)
			}
		}

		for _, f := range tc.forbid {
			if strings.Contains(out, f) {
				t.Fatalf("level %d leaked %q:\n%s", tc.level, f, out)
			}
		}
	}

	// Transport error redaction.
	apiBuf.Reset()
	redactLogs.Store(redactLevelContent)

	errRT := withRedactLogs(newAPILogTransport(matrixRoundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return nil, errors.New("sensitive-upstream-error")
	}), rootAPI.WithFields(logrus.Fields{"prefix": apiLogPrefix}), nil), &redactLogs)

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://matrix.example.org/_matrix/client/v3/sync", nil)

	resp, _ := errRT.RoundTrip(req)
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}

	if strings.Contains(apiBuf.String(), "sensitive-upstream-error") || !strings.Contains(apiBuf.String(), "[redacted,") {
		t.Fatalf("transport error not redacted:\n%s", apiBuf.String())
	}
}

func TestRedactRoomLabelAndHandleRetry(t *testing.T) {
	var buf bytes.Buffer

	rootLogger, _ := newLoggers()
	rootLogger.SetOutput(&buf)
	rootLogger.SetLevel(logrus.WarnLevel)

	dmRoom := id.RoomID("!dm:example.org")
	namedRoom := id.RoomID("!proj:example.org")

	c := &Client{
		rootLogger: rootLogger,
		logger:     rootLogger.WithFields(logrus.Fields{"prefix": logPrefix}),
		channels: map[id.RoomID]*Channel{
			dmRoom:    {ID: dmRoom, Name: "Alice Peer"},
			namedRoom: {ID: namedRoom, Name: "project-phoenix"},
		},
		dmChannels: map[id.RoomID][]id.UserID{
			dmRoom: {"@alice:example.org"},
		},
	}

	// "content": both DM and named room labels retained.
	c.SetRedactMessageLogs("content")

	if got := c.redactRoomLabel(namedRoom); !strings.Contains(got, "project-phoenix") {
		t.Fatalf("content level should retain named room, got %q", got)
	}

	// "users": DM label redacted, named non-DM room preserved.
	c.SetRedactMessageLogs("users")

	if got := c.redactRoomLabel(dmRoom); got != redactedMarker {
		t.Fatalf("users level should redact DM label, got %q", got)
	}

	if got := c.redactRoomLabel(namedRoom); !strings.Contains(got, "project-phoenix") {
		t.Fatalf("users level should retain named room, got %q", got)
	}

	// "all": named room redacted too.
	c.SetRedactMessageLogs("all")

	if got := c.redactRoomLabel(namedRoom); got != redactedMarker {
		t.Fatalf("all level should redact named room, got %q", got)
	}

	// HandleRetry redacts error details at >= content.
	c.SetRedactMessageLogs("content")

	_, _ = c.HandleRetry(t.Context(), "Upload", errors.New("POST /upload?filename=confidential.pdf: timeout"), 0, 1)

	if strings.Contains(buf.String(), "confidential.pdf") || !strings.Contains(buf.String(), "[redacted,") {
		t.Fatalf("HandleRetry leaked filename in error: %q", buf.String())
	}
}

type matrixRoundTripFunc func(*http.Request) (*http.Response, error)

func (f matrixRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
