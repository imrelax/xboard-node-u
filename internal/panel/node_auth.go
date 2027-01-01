package panel

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// An instance shares one decision with its machine children, never with
// other panel instances. Unknown is safe for prefetch after a failed handshake.
const (
	authUnknown int32 = iota
	authQuery
	authHeader
)

func (c *Client) rememberHeaderAuth(enabled *bool) {
	if enabled != nil && *enabled {
		c.headerAuth.Store(authHeader)
		return
	}
	// A slow response from an old worker cannot downgrade a running instance.
	c.headerAuth.CompareAndSwap(authUnknown, authQuery)
}

// AuthNegotiated distinguishes the safe initial default from an acknowledged mode.
func (c *Client) AuthNegotiated() bool { return c.headerAuth.Load() != authUnknown }

func (c *Client) HeaderAuth() bool { return c.headerAuth.Load() != authQuery }

func nodeAuthorization(token string) string {
	return "Bearer xbnode1." + base64.RawURLEncoding.EncodeToString([]byte(token))
}

// Preserve only same-origin redirects which keep the method and identity.
// A Location must never introduce new credentials or copy a header into a URL.
func panelRedirect(req *http.Request, via []*http.Request) error {
	first := via[0]
	a, b := first.URL, req.URL
	if len(via) >= 10 || req.Method != first.Method || b.User != nil ||
		!strings.EqualFold(a.Host, b.Host) || a.Scheme != b.Scheme || a.RawQuery != b.RawQuery {
		return http.ErrUseLastResponse
	}
	return nil
}

func wsTarget(raw string, nodeID, machineID int) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "ws" && u.Scheme != "wss") {
		return nil, errors.New("invalid WebSocket address")
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, errors.New("invalid WebSocket parameters")
	}
	key, id := "node_id", strconv.Itoa(nodeID)
	if machineID > 0 {
		key, id = "machine_id", strconv.Itoa(machineID)
	}
	for name, vals := range q {
		switch strings.ToLower(name) {
		case "token", "machine_id", "node_id", "node_type":
			if name != key || len(vals) != 1 || vals[0] != id {
				return nil, errors.New("WebSocket address conflicts with node authentication")
			}
		}
	}
	q.Set(key, id)
	u.RawQuery = q.Encode()
	return u, nil
}

// Preserve cancellation, timeout and errors.Is semantics without rendering
// request URLs, response bodies, remote close reasons or transport details.
type controlError struct {
	cause   error
	message string
}

func (e *controlError) Error() string { return e.message }
func (e *controlError) Unwrap() error { return e.cause }
func (e *controlError) Timeout() bool {
	var n net.Error
	return errors.As(e.cause, &n) && n.Timeout()
}

func safeControlError(stage string, err error) error {
	reason := "request failed"
	var escape url.EscapeError
	var timeout net.Error
	switch {
	case errors.Is(err, context.Canceled):
		reason = context.Canceled.Error()
	case errors.Is(err, context.DeadlineExceeded):
		reason = context.DeadlineExceeded.Error()
	case errors.As(err, &timeout) && timeout.Timeout():
		reason = "timeout"
	case errors.As(err, &escape):
		reason = "invalid URL escape"
	case strings.Contains(err.Error(), "failed to parse Location"):
		reason = "failed to parse Location"
	}
	return &controlError{cause: err, message: fmt.Sprintf("%s: %s", stage, reason)}
}

func safeRequestError(method, path string, err error) error {
	return &url.Error{Op: method, URL: path, Err: safeControlError("panel transport", err)}
}
