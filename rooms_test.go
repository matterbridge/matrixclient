package matrixclient

import (
	"sync"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestGetCachedRoomName(t *testing.T) {
	t.Parallel()

	var nilClient *Client
	if name, ok := nilClient.GetCachedRoomName("!r:example.org"); ok || name != "" {
		t.Fatalf("expected empty result for nil client, got (%q, %v)", name, ok)
	}

	c := &Client{
		mc:              &mautrix.Client{UserID: "@me:example.org"},
		defaultProvider: "example.org",
		channels: map[id.RoomID]*Channel{
			"!alias-local:example.org": {
				ID:    "!alias-local:example.org",
				Alias: "#alerts:example.org",
			},
			"!alias-remote:example.org": {
				ID:    "!alias-remote:example.org",
				Alias: "#alerts:other.org",
			},
			"!named:example.org": {
				ID:   "!named:example.org",
				Name: "#ops:prod",
			},
			"!unnamed-members:example.org": {
				ID: "!unnamed-members:example.org",
				Members: map[id.UserID]*User{
					"@me:example.org":    {},
					"@alice:example.org": {},
				},
			},
			"!unnamed-empty:example.org": {
				ID: "!unnamed-empty:example.org",
			},
			"!invited:example.org": {
				ID:   "!invited:example.org",
				Name: "#invited-room",
			},
			"!left:example.org": {
				ID:   "!left:example.org",
				Name: "#left-room",
			},
		},
		users: map[id.UserID]*User{
			"@alice:example.org": {MemberEventContent: &event.MemberEventContent{Displayname: "Alice"}},
		},
		invitations: map[id.RoomID]Invitation{
			"!invited:example.org": {},
		},
		leftRooms: map[id.RoomID]struct{}{
			"!left:example.org": {},
		},
	}

	tests := []struct {
		name     string
		roomID   id.RoomID
		wantName string
		wantOK   bool
	}{
		{name: "empty roomID", roomID: "", wantName: "", wantOK: false},
		{name: "unknown room", roomID: "!missing:example.org", wantName: "", wantOK: false},
		{name: "invited room excluded", roomID: "!invited:example.org", wantName: "", wantOK: false},
		{name: "left room excluded", roomID: "!left:example.org", wantName: "", wantOK: false},
		{name: "local canonical alias strips default provider", roomID: "!alias-local:example.org", wantName: "#alerts", wantOK: true},
		{name: "remote canonical alias converts colon", roomID: "!alias-remote:example.org", wantName: "#alerts/other.org", wantOK: true},
		{name: "named room converts colon", roomID: "!named:example.org", wantName: "#ops/prod", wantOK: true},
		{name: "unnamed room uses member label", roomID: "!unnamed-members:example.org", wantName: "#Alice", wantOK: true},
		{name: "unnamed empty room uses short ID", roomID: "!unnamed-empty:example.org", wantName: "#unnamed-unnamed-", wantOK: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotName, gotOK := c.GetCachedRoomName(tc.roomID)
			if gotOK != tc.wantOK || gotName != tc.wantName {
				t.Fatalf("GetCachedRoomName(%q) = (%q, %v), want (%q, %v)", tc.roomID, gotName, gotOK, tc.wantName, tc.wantOK)
			}
		})
	}

	// Verify GetCachedRoomName is strictly side-effect-free on unnamed rooms:
	// no listing/reporting state mutation and no background healRoomName goroutine.
	for _, roomID := range []id.RoomID{"!unnamed-members:example.org", "!unnamed-empty:example.org"} {
		ch := c.channels[roomID]
		if ch.listedAsChannel || ch.reportedName != "" || ch.droppedAsDirect {
			t.Fatalf("GetCachedRoomName(%q) mutated channel state: listed=%v reported=%q dropped=%v",
				roomID, ch.listedAsChannel, ch.reportedName, ch.droppedAsDirect)
		}

		if _, healing := c.nameHealing.Load(roomID); healing {
			t.Fatalf("GetCachedRoomName(%q) unexpectedly launched healRoomName", roomID)
		}
	}
}

func TestGetCachedRoomNameConcurrent(t *testing.T) {
	t.Parallel()

	roomID := id.RoomID("!concurrent:example.org")
	ch := &Channel{
		ID:   roomID,
		Name: "#ops",
	}
	c := &Client{
		channels: map[id.RoomID]*Channel{roomID: ch},
	}

	var wg sync.WaitGroup

	for range 4 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for range 200 {
				name, ok := c.GetCachedRoomName(roomID)
				if !ok || (name != "#ops" && name != "#ops-renamed") {
					t.Errorf("unexpected cached room name (%q, %v)", name, ok)
					return
				}
			}
		}()
	}

	wg.Add(1)

	go func() {
		defer wg.Done()

		for i := range 200 {
			ch.Lock()
			if i%2 == 0 {
				ch.Name = "#ops-renamed"
			} else {
				ch.Name = "#ops"
			}
			ch.Unlock()
		}
	}()

	wg.Wait()
}
