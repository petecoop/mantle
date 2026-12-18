package hearth

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The Pusher HTTP API, which the reverb broadcast connection publishes
// through from processes that don't hold the hub, such as queue workers.

// signatureTolerance is how far a request's auth_timestamp may be from now.
const signatureTolerance = 600 * time.Second

// maxBody limits a publish request's body.
const maxBody = 1 << 20

// signed checks each request's Pusher signature before handle answers it.
func (h *sockets) signed(handle func(w http.ResponseWriter, r *http.Request, body []byte)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		id, key, secret := h.settings.ID, h.settings.Key, h.settings.Secret
		h.mu.Unlock()

		if r.PathValue("app") != id {
			http.Error(w, "No matching application for ID ["+r.PathValue("app")+"].", http.StatusNotFound)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			http.Error(w, "The request body couldn't be read.", http.StatusRequestEntityTooLarge)
			return
		}
		query, _ := url.ParseQuery(r.URL.RawQuery)
		if query.Get("auth_key") != key || !verify(secret, r.Method, r.URL.EscapedPath(), query, body, time.Now()) {
			http.Error(w, "Authentication signature invalid.", http.StatusUnauthorized)
			return
		}

		handle(w, r, body)
	})
}

// verify reports whether the query's auth_signature signs the method, path,
// and the other parameters, with the body's own MD5 in place of body_md5, and
// whether its auth_timestamp is recent.
func verify(secret, method, path string, query url.Values, body []byte, now time.Time) bool {
	timestamp, err := strconv.ParseInt(query.Get("auth_timestamp"), 10, 64)
	if err != nil || now.Sub(time.Unix(timestamp, 0)).Abs() > signatureTolerance {
		return false
	}

	params := map[string]string{}
	for key := range query {
		if key != "auth_signature" && key != "body_md5" {
			params[strings.ToLower(key)] = query.Get(key)
		}
	}
	if len(body) > 0 {
		digest := md5.Sum(body)
		params["body_md5"] = hex.EncodeToString(digest[:])
	}
	keys := make([]string, 0, len(params))
	for key := range params {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	pairs := make([]string, len(keys))
	for i, key := range keys {
		pairs[i] = key + "=" + params[key]
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(method + "\n" + path + "\n" + strings.Join(pairs, "&")))
	expected := hex.EncodeToString(mac.Sum(nil))

	return hmac.Equal([]byte(query.Get("auth_signature")), []byte(expected))
}

// published is an event in a publish request. Data is usually a string of
// JSON, but some clients send the object itself.
type published struct {
	Name     string          `json:"name"`
	Channel  string          `json:"channel"`
	Channels []string        `json:"channels"`
	Data     json.RawMessage `json:"data"`
	SocketID string          `json:"socket_id"`
}

func (p published) publish(h *sockets) bool {
	channels := p.Channels
	if p.Channel != "" {
		channels = append(channels, p.Channel)
	}
	if p.Name == "" || len(channels) == 0 {
		return false
	}
	data := string(p.Data)
	var text string
	if json.Unmarshal(p.Data, &text) == nil {
		data = text
	}
	h.deliver(p.Name, channels, data, p.SocketID)

	return true
}

func (h *sockets) events(w http.ResponseWriter, _ *http.Request, body []byte) {
	var event published
	if json.Unmarshal(body, &event) != nil || !event.publish(h) {
		http.Error(w, "The event needs a name, channels, and data.", http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{})
}

func (h *sockets) batchEvents(w http.ResponseWriter, _ *http.Request, body []byte) {
	var batch struct {
		Batch []published `json:"batch"`
	}
	if json.Unmarshal(body, &batch) != nil {
		http.Error(w, "The batch couldn't be read.", http.StatusBadRequest)
		return
	}
	for _, event := range batch.Batch {
		if !event.publish(h) {
			http.Error(w, "Each event needs a name, a channel, and data.", http.StatusBadRequest)
			return
		}
	}
	writeJSON(w, map[string]any{"batch": make([]struct{}, len(batch.Batch))})
}

func (h *sockets) connectionCount(w http.ResponseWriter, _ *http.Request, _ []byte) {
	h.mu.Lock()
	count := len(h.sockets)
	h.mu.Unlock()
	writeJSON(w, map[string]any{"connections": count})
}

func (h *sockets) channelList(w http.ResponseWriter, r *http.Request, _ []byte) {
	prefix := r.URL.Query().Get("filter_by_prefix")
	userCount := strings.Contains(r.URL.Query().Get("info"), "user_count")

	h.mu.Lock()
	defer h.mu.Unlock()
	channels := map[string]any{}
	for name, c := range h.channels {
		if len(c.subscribers) == 0 || !strings.HasPrefix(name, prefix) {
			continue
		}
		info := map[string]any{}
		if userCount && c.kind == presence {
			info["user_count"] = len(c.members)
		}
		channels[name] = info
	}
	writeJSON(w, map[string]any{"channels": channels})
}

func (h *sockets) channelInfo(w http.ResponseWriter, r *http.Request, _ []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	info := map[string]any{"occupied": false}
	if c := h.channels[r.PathValue("channel")]; c != nil && len(c.subscribers) > 0 {
		info["occupied"] = true
		if c.kind == presence {
			info["user_count"] = len(c.members)
		} else {
			info["subscription_count"] = len(c.subscribers)
		}
	}
	writeJSON(w, info)
}

func (h *sockets) channelUsers(w http.ResponseWriter, r *http.Request, _ []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.channels[r.PathValue("channel")]
	if c == nil || c.kind != presence {
		writeJSON(w, map[string]any{"users": []any{}})
		return
	}
	users := []map[string]json.RawMessage{}
	for _, m := range c.roster() {
		users = append(users, map[string]json.RawMessage{"id": m.id})
	}
	writeJSON(w, map[string]any{"users": users})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
