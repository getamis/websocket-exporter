package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const probeTimeout = 5 * time.Second

func probeHandler(w http.ResponseWriter, r *http.Request) {
	params := r.URL.Query()
	for _, name := range []string{"message", "contains", "target"} {
		if values := params[name]; len(values) != 1 {
			http.Error(w, "Specify one '"+name+"' parameter", http.StatusBadRequest)
			return
		}
	}
	target := params.Get("target")
	u, err := url.Parse(target)
	if err != nil || u.Host == "" || (u.Scheme != "ws" && u.Scheme != "wss") {
		http.Error(w, "Invalid WebSocket target", http.StatusBadRequest)
		return
	}

	// Each request owns its metrics; concurrent scrapers cannot overwrite them.
	success := prometheus.NewGauge(prometheus.GaugeOpts{Name: "websocket_successful", Help: "( 0 = false , 1 = true )"})
	responseTime := prometheus.NewGauge(prometheus.GaugeOpts{Name: "websocket_response_time", Help: "( Time until we get EOSE in ms; 0 for failed )"})
	status := prometheus.NewGauge(prometheus.GaugeOpts{Name: "websocket_status_code", Help: "( 101 is normal status code for ws )"})
	start := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), probeTimeout)
	defer cancel()
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = probeTimeout
	headers := http.Header{"User-Agent": []string{"websocket-exporter/0.1.0"}}
	conn, resp, err := dialer.DialContext(ctx, u.String(), headers)
	statusCode := 0
	if resp != nil {
		statusCode = resp.StatusCode
		status.Set(float64(statusCode))
	}
	if conn != nil {
		defer conn.Close()
	}
	if err != nil || conn == nil || resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		log.Printf("WebSocket dial failed: target=%s status=%d error=%v", target, statusCode, err)
	} else {
		deadline, _ := ctx.Deadline()
		err = conn.SetReadDeadline(deadline)
		if err == nil {
			err = conn.SetWriteDeadline(deadline)
		}
		if err == nil {
			err = conn.WriteMessage(websocket.TextMessage, []byte(params.Get("message")))
		}
		for err == nil {
			var message []byte
			_, message, err = conn.ReadMessage()
			if err == nil && strings.Contains(string(message), params.Get("contains")) {
				success.Set(1)
				responseTime.Set(float64(time.Since(start).Milliseconds()))
				break
			}
		}
		if err != nil {
			log.Printf("WebSocket probe failed: target=%s status=%d error=%v", target, statusCode, err)
		}
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(success, status, responseTime)
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(w, r)
}

func main() {
	port := flag.Int("port", 9143, "Port Number to listen")
	host := flag.String("host", "127.0.0.1", "Host to listen")
	flag.Parse()
	addr := fmt.Sprint(*host, ":", *port)
	http.HandleFunc("/probe", probeHandler)
	log.Printf("Starting exporter on addr: %s", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}
