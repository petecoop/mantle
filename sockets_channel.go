package mantle

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
)

type kind uint8

const (
	public kind = iota
	private
	presence
)

// A channel and its subscribers. The hub's lock guards it.
type channel struct {
	name string
	kind kind
	// caches reports whether the channel replays its latest event to each new
	// subscriber, and cached is that event, kept while anyone subscribes.
	caches bool
	cached []byte

	subscribers map[string]*subscription
	// members are a presence channel's users by their ID's text, so the number
	// 1 and the string "1" are the same user.
	members map[string]*member
	joins   uint64
}

type subscription struct {
	socket *socket
	// userKey identifies the presence member the subscription belongs to.
	userKey string
}

type member struct {
	id, info json.RawMessage
	sockets  int
	joined   uint64
}

func newChannel(name string) *channel {
	c := &channel{name: name, subscribers: map[string]*subscription{}}
	switch {
	case strings.HasPrefix(name, "private-cache-"):
		c.kind, c.caches = private, true
	case strings.HasPrefix(name, "presence-cache-"):
		c.kind, c.caches = presence, true
	case strings.HasPrefix(name, "cache-"):
		c.caches = true
	case strings.HasPrefix(name, "private-"):
		c.kind = private
	case strings.HasPrefix(name, "presence-"):
		c.kind = presence
	}
	if c.kind == presence {
		c.members = map[string]*member{}
	}

	return c
}

// subscribe adds s and reports whether it brings a new member to a presence
// channel.
func (c *channel) subscribe(s *socket, m *member) (joined bool) {
	c.unsubscribe(s.id)
	sub := &subscription{socket: s}
	c.subscribers[s.id] = sub
	if m == nil {
		return false
	}

	sub.userKey = userKey(m.id)
	existing, ok := c.members[sub.userKey]
	if !ok {
		c.joins++
		m.joined = c.joins
		c.members[sub.userKey], existing = m, m
	}
	existing.sockets++

	return !ok
}

// unsubscribe removes the socket and returns the member who left with it,
// when it was their last connection to a presence channel.
func (c *channel) unsubscribe(socket string) (left *member) {
	sub, ok := c.subscribers[socket]
	if !ok {
		return nil
	}
	delete(c.subscribers, socket)
	if sub.userKey == "" {
		return nil
	}
	m := c.members[sub.userKey]
	if m.sockets--; m.sockets > 0 {
		return nil
	}
	delete(c.members, sub.userKey)

	return m
}

// broadcast sends frame to every subscriber but the socket except.
func (c *channel) broadcast(frame []byte, except string) {
	for id, sub := range c.subscribers {
		if id != except {
			sub.socket.send(frame)
		}
	}
}

func (c *channel) roster() []*member {
	members := make([]*member, 0, len(c.members))
	for _, m := range c.members {
		members = append(members, m)
	}
	slices.SortFunc(members, func(a, b *member) int { return int(a.joined) - int(b.joined) })

	return members
}

// subscriptionData is the data of pusher_internal:subscription_succeeded:
// the members of a presence channel, or an empty object.
func (c *channel) subscriptionData() []byte {
	if c.kind != presence {
		return []byte("{}")
	}
	members := c.roster()
	ids := make([]json.RawMessage, len(members))
	hash := make(map[string]json.RawMessage, len(members))
	for i, m := range members {
		ids[i] = m.id
		hash[userKey(m.id)] = cmpRaw(m.info, json.RawMessage("{}"))
	}
	data, _ := json.Marshal(map[string]any{"presence": map[string]any{"count": len(members), "ids": ids, "hash": hash}})

	return data
}

// userKey returns the text of a user ID, so a numeric and a string ID that
// read the same name the same user.
func userKey(id json.RawMessage) string {
	var s string
	if json.Unmarshal(id, &s) == nil {
		return s
	}

	return string(bytes.TrimSpace(id))
}

func cmpRaw(v, fallback json.RawMessage) json.RawMessage {
	if len(v) == 0 || string(v) == "null" {
		return fallback
	}

	return v
}
