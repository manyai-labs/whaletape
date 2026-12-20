//go:build !js

// Native loopback HTTP signing sidecar for tradoor-server's Phase 4 Lighter Advanced
// maker execution adapter (POST /sign, GET /health).
//
// Security invariants:
// - Binds strictly to loopback (`127.0.0.1:18499` by default).
// - Never logs, persists, or caches API private keys.
// - Never performs outbound network requests (pure local cryptographic signing).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"time"
)

const maxSignBodyBytes = 1 << 20

func signHandler(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if req.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "POST required"})
		return
	}
	defer func() {
		if p := recover(); p != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": fmt.Sprintf("panic: %v", p)})
		}
	}()
	body, err := io.ReadAll(io.LimitReader(req.Body, maxSignBodyBytes))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
		return
	}
	var r request
	if err := json.Unmarshal(body, &r); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
		return
	}
	res, err := handle(r)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(res)
}

func newMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "service": "lighter-signer"})
	})
	mux.HandleFunc("/sign", signHandler)
	return mux
}

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func main() {
	defaultBind := os.Getenv("TRADOOR_LIGHTER_SIGNER_BIND")
	if defaultBind == "" {
		defaultBind = "127.0.0.1:18499"
	}
	bind := flag.String("bind", defaultBind, "loopback listen address")
	flag.Parse()

	if !isLoopbackAddr(*bind) {
		log.Fatalf("refusing to bind lighter signer on non-loopback address %q", *bind)
	}
	srv := &http.Server{
		Addr:              *bind,
		Handler:           newMux(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("tradoor lighter native signer listening on http://%s", *bind)
	log.Fatal(srv.ListenAndServe())
}
