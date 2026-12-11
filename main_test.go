package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func doProbe(target string) (string, error) {
	server := httptest.NewServer(http.HandlerFunc(probeHandler))
	defer server.Close()
	query := url.Values{"message": {"subscribe"}, "contains": {"subscribed"}, "target": {target}}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL+"/probe?"+query.Encode(), nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}

func probe(t *testing.T, target string) string {
	t.Helper()
	body, err := doProbe(target)
	if err != nil {
		t.Fatalf("exporter must return metrics, not EOF: %v", err)
	}
	return body
}

func TestConnectionRefusedReturnsFailureMetrics(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	body := probe(t, "ws://"+addr)
	if !strings.Contains(body, "websocket_successful 0\n") || !strings.Contains(body, "websocket_status_code 0\n") {
		t.Fatal(body)
	}
}

func TestRejectedHandshakeReturnsFailureMetrics(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "blocked", http.StatusForbidden) }))
	defer target.Close()
	body := probe(t, "ws"+strings.TrimPrefix(target.URL, "http"))
	if !strings.Contains(body, "websocket_successful 0\n") || !strings.Contains(body, "websocket_status_code 403\n") {
		t.Fatal(body)
	}
}

func TestTLSFailureReturnsFailureMetrics(t *testing.T) {
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer target.Close()
	body := probe(t, "wss"+strings.TrimPrefix(target.URL, "https"))
	if !strings.Contains(body, "websocket_successful 0\n") {
		t.Fatal(body)
	}
}

func subscriptionServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/reject" {
			http.Error(w, "blocked", http.StatusForbidden)
			return
		}
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err == nil {
			conn.WriteMessage(websocket.TextMessage, []byte("subscribed"))
		}
	}))
}

func TestSuccessfulSubscription(t *testing.T) {
	target := subscriptionServer()
	defer target.Close()
	body := probe(t, "ws"+strings.TrimPrefix(target.URL, "http"))
	if !strings.Contains(body, "websocket_successful 1\n") || !strings.Contains(body, "websocket_status_code 101\n") {
		t.Fatal(body)
	}
}

func TestReadTimeoutReturnsMetricsWithinScrapeBudget(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.ReadMessage()
		conn.ReadMessage()
	}))
	defer target.Close()
	start := time.Now()
	body := probe(t, "ws"+strings.TrimPrefix(target.URL, "http"))
	if time.Since(start) > 7*time.Second || !strings.Contains(body, "websocket_successful 0\n") {
		t.Fatal(body)
	}
}

func TestConcurrentProbeResultsStayIsolated(t *testing.T) {
	target := subscriptionServer()
	defer target.Close()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			path, expected := "/ok", "websocket_successful 1\n"
			if i%2 == 0 {
				path, expected = "/reject", "websocket_successful 0\n"
			}
			body, err := doProbe("ws" + strings.TrimPrefix(target.URL, "http") + path)
			if err != nil {
				t.Error(err)
				return
			}
			if !strings.Contains(body, expected) {
				t.Error(body)
			}
		}(i)
	}
	wg.Wait()
}
