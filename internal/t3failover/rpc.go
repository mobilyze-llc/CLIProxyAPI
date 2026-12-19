//go:build unix

package t3failover

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

var (
	ErrAuthBlocked     = errors.New("blocked_auth")
	ErrProtocolBlocked = errors.New("blocked_protocol")
	errSnapshot        = errors.New("fresh snapshot required")
	errRPC             = errors.New("RPC failed")
)

func AcquireTicket(ctx context.Context, h Host) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+"/api/auth/websocket-ticket", nil)
	if err != nil {
		return "", errRPC
	}
	req.Header.Set("Authorization", "Bearer "+h.token)
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: noRedirect}
	resp, errDo := client.Do(req)
	if errDo != nil {
		return "", errRPC
	}
	var result struct{ Ticket string }
	errRead := readResponse(resp, &result)
	if resp.StatusCode == 401 || resp.StatusCode == 403 {
		return "", ErrAuthBlocked
	}
	if errRead != nil || result.Ticket == "" {
		return "", errRPC
	}
	return result.Ticket, nil
}

type rpc struct {
	ws         *websocket.Conn
	cancel     context.CancelFunc
	writer     sync.Mutex
	next       atomic.Uint64
	taskStream atomic.Uint64
	calls      sync.Map
}

func connect(ctx context.Context, h Host) (*rpc, error) {
	ticket, err := AcquireTicket(ctx, h)
	if err != nil {
		return nil, err
	}
	dialer := net.Dialer{KeepAlive: 30 * time.Second}
	stop := func() bool { return false }
	defer func() { stop() }()
	d := websocket.Dialer{NetDialContext: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
		conn, errConn := dialer.DialContext(dialCtx, network, addr)
		if errConn == nil {
			stop = context.AfterFunc(ctx, func() {
				if errClose := conn.Close(); errClose != nil && !errors.Is(errClose, net.ErrClosed) {
					logrus.Warn("WebSocket handshake close failed")
				}
			})
		}
		return conn, errConn
	}}
	address := "ws" + strings.TrimPrefix(h.BaseURL, "http") + "/ws?orchestrationProtocol=2&wsTicket=" + url.QueryEscape(ticket)
	ws, resp, errDial := d.DialContext(ctx, address, nil)
	if errDial != nil {
		if resp != nil {
			if errClose := resp.Body.Close(); errClose != nil {
				logrus.Warn("handshake response close failed")
			}
			switch resp.StatusCode {
			case 426:
				return nil, ErrProtocolBlocked
			case 401, 403:
				return nil, ErrAuthBlocked
			}
		}
		return nil, errRPC
	}
	return &rpc{ws: ws}, nil
}

func (c *rpc) close() {
	if errClose := c.ws.Close(); errClose != nil && !errors.Is(errClose, net.ErrClosed) {
		logrus.Warn("WebSocket close failed")
	}
}

type request struct {
	Tag     string   `json:"_tag"`
	ID      string   `json:"id"`
	Method  string   `json:"tag"`
	Payload any      `json:"payload"`
	Headers []string `json:"headers"`
}

func (c *rpc) write(ctx context.Context, msg any) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return errRPC
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if c.ws.WriteMessage(websocket.TextMessage, data) != nil {
		c.close()
		if c.cancel != nil {
			c.cancel()
		}
		return errRPC
	}
	return nil
}

func (c *rpc) startTaskStream(ctx context.Context) error {
	id := c.next.Add(1)
	c.taskStream.Store(id)
	if err := c.write(ctx, request{"Request", strconv.FormatUint(id, 10), "scheduledTasks.subscribe", struct{}{}, []string{}}); err != nil {
		c.taskStream.CompareAndSwap(id, 0)
		return err
	}
	return nil
}

func (c *rpc) isTaskStream(id string) bool {
	current := c.taskStream.Load()
	return current != 0 && id == strconv.FormatUint(current, 10)
}

func (c *rpc) clearTaskStream(id string) bool {
	current := c.taskStream.Load()
	if current == 0 || id != strconv.FormatUint(current, 10) {
		return false
	}
	return c.taskStream.CompareAndSwap(current, 0)
}

func (c *rpc) call(ctx context.Context, method string, payload, out any) error {
	return c.callSend(ctx, ctx, method, payload, out, false)
}

func (c *rpc) callSoftAuth(ctx context.Context, method string, payload, out any) error {
	return c.callSend(ctx, ctx, method, payload, out, true)
}

type callResult struct {
	data json.RawMessage
	err  error
}

type callWaiter struct {
	allowAuthDenied bool
	ch              chan callResult
}

func (c *rpc) callSend(sendCtx, waitCtx context.Context, method string, payload, out any, allowAuthDenied bool) error {
	id := strconv.FormatUint(c.next.Add(1), 10)
	ch := make(chan callResult, 1)
	c.calls.Store(id, callWaiter{allowAuthDenied, ch})
	defer c.calls.Delete(id)
	if err := c.write(sendCtx, request{"Request", id, method, payload, []string{}}); err != nil {
		return err
	}
	select {
	case <-waitCtx.Done():
		return waitCtx.Err()
	case result := <-ch:
		if result.err != nil {
			return result.err
		}
		if result.data == nil || (out != nil && json.Unmarshal(result.data, out) != nil) {
			return errRPC
		}
		return nil
	}
}

type frame struct {
	Tag       string `json:"_tag"`
	RequestID string
	Values    []json.RawMessage
	Exit      struct {
		Tag   string `json:"_tag"`
		Value json.RawMessage
		Cause []struct {
			Error struct {
				Tag string `json:"_tag"`
			}
		}
	}
}

func (c *rpc) read(ctx context.Context, onFrame func(), onItem func(json.RawMessage) error, onTask func(json.RawMessage), onTaskExit func(bool)) error {
	for {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			return errRPC
		}
		var f frame
		if json.Unmarshal(data, &f) != nil {
			return errRPC
		}
		onFrame()
		switch f.Tag {
		case "Ping":
			if errPong := c.write(ctx, struct {
				Tag string `json:"_tag"`
			}{"Pong"}); errPong != nil {
				return errPong
			}
		case "Pong":
		case "Chunk":
			switch {
			case f.RequestID == "0":
				for _, value := range f.Values {
					if errItem := onItem(value); errItem != nil {
						return errItem
					}
				}
			case c.isTaskStream(f.RequestID):
				for _, value := range f.Values {
					onTask(value)
				}
			default:
				return errRPC
			}
			if errAck := c.write(ctx, struct {
				Tag string `json:"_tag"`
				ID  string `json:"requestId"`
			}{"Ack", f.RequestID}); errAck != nil {
				return errAck
			}
		case "Exit":
			authDenied := false
			for _, cause := range f.Exit.Cause {
				if cause.Error.Tag == "EnvironmentAuthorizationError" {
					authDenied = true
				}
			}
			if f.RequestID == "0" {
				if authDenied {
					return ErrAuthBlocked
				}
				return errSnapshot
			}
			if c.clearTaskStream(f.RequestID) {
				onTaskExit(authDenied)
				continue
			}
			value, _ := c.calls.LoadAndDelete(f.RequestID)
			waiter, _ := value.(callWaiter)
			result := callResult{data: f.Exit.Value}
			if f.Exit.Tag != "Success" {
				result.err = errRPC
			}
			if authDenied {
				if !waiter.allowAuthDenied {
					return ErrAuthBlocked
				}
				result.err = ErrAuthBlocked
			}
			if waiter.ch != nil {
				waiter.ch <- result
			}
		}
	}
}
