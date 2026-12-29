package mcp

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestRoutingGuardTrickledBodyCutOff cuts a POST whose body does not
// arrive within the read deadline.
func TestRoutingGuardTrickledBodyCutOff(t *testing.T) {
	orig := bodyReadTimeout
	bodyReadTimeout = 150 * time.Millisecond
	t.Cleanup(func() { bodyReadTimeout = orig })

	ts, st, _, _ := newTestStack(t, Options{})
	_, _, token := streamWithSource(t, st, "github")
	host, _, err := net.SplitHostPort(ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("addr: %v", err)
	}

	// Headers promising 512 bytes, then a few and silence: the body
	// never finishes. Auth has to pass or the guard never reads it.
	conn, err := net.DialTimeout("tcp", ts.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	req := "POST /mcp HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Authorization: Bearer " + token + "\r\n" +
		"Content-Type: application/json\r\n" +
		"Accept: application/json, text/event-stream\r\n" +
		"Content-Length: 512\r\n\r\n" +
		`{"partial`
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write headers: %v", err)
	}

	// The cut must land inside the bound: an answer arrives and the
	// server closes the connection (the body was never drained).
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("read deadline: %v", err)
	}
	resp, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("the trickle was never cut: %v", err)
	}
	if !strings.Contains(string(resp), "400 Bad Request") {
		t.Fatalf("cut answer = %q, want 400", resp)
	}
}

// TestRoutingGuardStreamSurvivesBodyDeadline keeps an events/stream
// response open past the body deadline after a normal POST body.
func TestRoutingGuardStreamSurvivesBodyDeadline(t *testing.T) {
	orig := bodyReadTimeout
	bodyReadTimeout = 150 * time.Millisecond
	t.Cleanup(func() { bodyReadTimeout = orig })

	ctx := context.Background()
	ts, st, log, _ := newTestStack(t, Options{AdvertiseEvents: true})
	_, streamID, token := streamWithSource(t, st, "github")

	var conn net.Conn
	client := newPushSSEClient(t, ts.URL+"/mcp", token)
	client.client.Transport = &bearerTransport{
		token: token,
		base: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				c, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				conn = c
				return c, nil
			},
		},
	}

	resp := client.stream(ctx, streamParams("github.webhook", streamID, "", 1000))
	defer resp.Body.Close()
	if conn == nil {
		t.Fatal("stream dial did not capture the connection")
	}
	reader := bufio.NewReader(resp.Body)
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("read deadline: %v", err)
	}
	active := client.readFrame(reader)
	if frameMethod(active) != notificationActive {
		t.Fatalf("first frame = %q, want %s", frameMethod(active), notificationActive)
	}

	// Past the armed deadline and the stream's read tick. An inherited
	// deadline would already have closed the response.
	time.Sleep(bodyReadTimeout + 400*time.Millisecond)
	appendEnvelope(t, log, streamID, "evt_after", time.Now().UTC())
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("read deadline: %v", err)
	}
	msg := client.readFrame(reader)
	if frameMethod(msg) != notificationEvent {
		t.Fatalf("frame after the body deadline = %q, want a live event", frameMethod(msg))
	}
	p := frameParams(t, msg)
	if id, _ := p["eventId"].(string); id != "evt_after" {
		t.Fatalf("eventId = %q, want evt_after", id)
	}
}

// TestBodyDeadlineCutsUnauthenticatedTrickle cuts a POST whose body
// never arrives even though auth rejects the request first: the
// post-handler drain inherits the deadline armed at entry.
func TestBodyDeadlineCutsUnauthenticatedTrickle(t *testing.T) {
	orig := bodyReadTimeout
	bodyReadTimeout = 150 * time.Millisecond
	t.Cleanup(func() { bodyReadTimeout = orig })

	ts, _, _, _ := newTestStack(t, Options{})
	host, _, err := net.SplitHostPort(ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("addr: %v", err)
	}

	// No token: auth answers 401 without reading, leaving the body to
	// the drain. Headers promising 512 bytes, then a few and silence.
	conn, err := net.DialTimeout("tcp", ts.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	req := "POST /mcp HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Content-Type: application/json\r\n" +
		"Accept: application/json, text/event-stream\r\n" +
		"Content-Length: 512\r\n\r\n" +
		`{"partial`
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write headers: %v", err)
	}

	// The 401 is flushed, then the cut closes the connection.
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("read deadline: %v", err)
	}
	resp, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("the trickle was never cut: %v", err)
	}
	if !strings.Contains(string(resp), "401 Unauthorized") {
		t.Fatalf("cut answer = %q, want the auth 401", resp)
	}
}

// TestBodyDeadlineCutsNonPostTrickle cuts a non-POST request whose
// body never arrives: the SDK refuses the method without reading, and
// the post-handler drain inherits the deadline armed at entry.
func TestBodyDeadlineCutsNonPostTrickle(t *testing.T) {
	orig := bodyReadTimeout
	bodyReadTimeout = 150 * time.Millisecond
	t.Cleanup(func() { bodyReadTimeout = orig })

	ts, st, _, _ := newTestStack(t, Options{})
	_, _, token := streamWithSource(t, st, "github")
	host, _, err := net.SplitHostPort(ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("addr: %v", err)
	}

	conn, err := net.DialTimeout("tcp", ts.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	req := "PUT /mcp HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Authorization: Bearer " + token + "\r\n" +
		"Content-Type: application/json\r\n" +
		"Content-Length: 512\r\n\r\n" +
		`{"partial`
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write headers: %v", err)
	}

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("read deadline: %v", err)
	}
	resp, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("the trickle was never cut: %v", err)
	}
	if !strings.Contains(string(resp), "405 Method Not Allowed") {
		t.Fatalf("cut answer = %q, want the method 405", resp)
	}
}
