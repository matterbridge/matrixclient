package matrixclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/sirupsen/logrus"
)

var errStubUnused = errors.New("unused in test")

type stubConfirmingCrypto struct {
	verified bool
}

func (s *stubConfirmingCrypto) Init(context.Context) error { return nil }
func (s *stubConfirmingCrypto) Close() error               { return nil }
func (s *stubConfirmingCrypto) ProcessSyncResponse(context.Context, *mautrix.RespSync, string) {
}

func (s *stubConfirmingCrypto) RequestSession(context.Context, id.RoomID, id.SenderKey, id.SessionID, id.UserID, id.DeviceID) {
}

func (s *stubConfirmingCrypto) WaitForSession(context.Context, id.RoomID, id.SenderKey, id.SessionID, time.Duration) bool {
	return false
}

func (s *stubConfirmingCrypto) Decrypt(context.Context, *event.Event) (*event.Event, error) {
	return nil, errStubUnused
}

func (s *stubConfirmingCrypto) Encrypt(context.Context, id.RoomID, event.Type, any) (*event.EncryptedEventContent, error) {
	return nil, errStubUnused
}

func (s *stubConfirmingCrypto) DeviceVerified(context.Context) (bool, error) {
	return s.verified, nil
}

func (s *stubConfirmingCrypto) DeviceVerifiedWithConfirm(ctx context.Context, confirm func(context.Context) error) (bool, error) {
	err := confirm(ctx)
	if err != nil {
		return false, err
	}

	return s.verified, nil
}

type ownDeviceTestEnv struct {
	client  *Client
	getHits *atomic.Int32
	putHits *atomic.Int32
	failGet *atomic.Bool
	advance func(time.Duration)
}

func newOwnDeviceTestEnv(t *testing.T) *ownDeviceTestEnv {
	t.Helper()

	var (
		getHits atomic.Int32
		putHits atomic.Int32
		failGet atomic.Bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/_matrix/client/v3/devices/DEV1":
			getHits.Add(1)

			if failGet.Load() {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"errcode": "M_NOT_FOUND",
					"error":   "device deleted",
				})

				return
			}

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"device_id":    "DEV1",
				"display_name": "matterircd",
			})
		case r.Method == http.MethodPut && r.URL.Path == "/_matrix/client/v3/devices/DEV1":
			putHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	mc, err := mautrix.NewClient(srv.URL, "@alice:example.com", "tok")
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	mc.DeviceID = "DEV1"

	var (
		clockMu sync.Mutex
		now     = time.Date(2027, 1, 2, 6, 35, 9, 0, time.UTC)
	)

	c := &Client{
		mc:     mc,
		cred:   Credentials{DeviceName: "matterircd"},
		crypto: &stubConfirmingCrypto{verified: true},
		logger: logrus.NewEntry(logrus.New()),
		watchdogClock: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()

			return now
		},
	}

	return &ownDeviceTestEnv{
		client:  c,
		getHits: &getHits,
		putHits: &putHits,
		failGet: &failGet,
		advance: func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		},
	}
}

func TestOwnDeviceConfirmCacheAvoidsDuplicateLoginGetDevice(t *testing.T) {
	t.Run("reuses fresh confirmation from applyDeviceName and refreshes after TTL", func(t *testing.T) {
		env := newOwnDeviceTestEnv(t)

		env.client.applyDeviceName(t.Context())

		if got := env.getHits.Load(); got != 1 {
			t.Fatalf("expected 1 GetDeviceInfo during applyDeviceName, got %d", got)
		}

		if got := env.putHits.Load(); got != 0 {
			t.Fatalf("expected 0 SetDeviceInfo when name matches, got %d", got)
		}

		env.advance(18 * time.Second)

		verified, err := env.client.DeviceVerified(t.Context())
		if err != nil || !verified {
			t.Fatalf("expected verified=true err=nil from cache hit, got verified=%v err=%v", verified, err)
		}

		if got := env.getHits.Load(); got != 1 {
			t.Fatalf("expected duplicate GetDeviceInfo skipped within TTL, got %d total calls", got)
		}

		env.advance(ownDeviceConfirmTTL)

		verified, err = env.client.DeviceVerified(t.Context())
		if err != nil || !verified {
			t.Fatalf("expected verified=true err=nil after TTL refresh, got verified=%v err=%v", verified, err)
		}

		if got := env.getHits.Load(); got != 2 {
			t.Fatalf("expected server re-query after TTL expiry, got %d total calls", got)
		}
	})

	t.Run("server error and logout invalidate cached confirmation", func(t *testing.T) {
		env := newOwnDeviceTestEnv(t)
		env.failGet.Store(true)

		verified, err := env.client.DeviceVerified(t.Context())
		if err == nil || verified {
			t.Fatalf("expected error on server-deleted device, got verified=%v err=%v", verified, err)
		}

		if got := env.getHits.Load(); got != 1 {
			t.Fatalf("expected 1 GetDeviceInfo call on error, got %d", got)
		}

		env.failGet.Store(false)
		env.client.noteOwnDeviceConfirmed("DEV1")
		env.client.Logout()

		verified, err = env.client.DeviceVerified(t.Context())
		if err != nil || !verified {
			t.Fatalf("expected verified=true after post-logout re-check, got verified=%v err=%v", verified, err)
		}

		if got := env.getHits.Load(); got != 2 {
			t.Fatalf("expected GetDeviceInfo after Logout cleared cache, got %d", got)
		}
	})
}
