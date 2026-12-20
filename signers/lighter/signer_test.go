//go:build !js

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestNativeSignerGeneratesKeyAndSignsPostOnlyOrderAndCancel(t *testing.T) {
	gen, err := handle(request{Op: "generate"})
	if err != nil {
		t.Fatalf("generate key failed: %v", err)
	}
	priv, ok := gen["privateKey"].(string)
	if !ok || priv == "" {
		t.Fatalf("expected non-empty privateKey, got %#v", gen)
	}

	// Sign a Lighter Advanced POST_ONLY (tif=2) order through the HTTP /sign handler.
	mux := newMux()
	payload, _ := json.Marshal(request{
		Op:      "order",
		Key:     priv,
		Chain:   304,
		Account: 12345,
		ApiKey:  1,
		Nonce:   100,
		Order: order{
			Market:      1,
			ClientOrder: 42,
			Base:        100,
			Price:       1000000,
			Ask:         0,
			Type:        0, // LIMIT
			Tif:         2, // POST_ONLY
			Reduce:      0,
			Trigger:     0,
			Expiry:      -1,
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/sign", bytes.NewReader(payload))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /sign failed status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp["txInfo"] == nil || resp["txHash"] == nil {
		t.Fatalf("expected txInfo and txHash, got %#v", resp)
	}

	// Sign a cancel order as well.
	cancelRes, err := handle(request{
		Op:      "cancel",
		Key:     priv,
		Chain:   304,
		Account: 12345,
		ApiKey:  1,
		Nonce:   101,
		Market:  1,
		Index:   42,
	})
	if err != nil || cancelRes["txInfo"] == nil {
		t.Fatalf("cancel sign failed: res=%#v err=%v", cancelRes, err)
	}

	// Verify loopback bind guard.
	if !isLoopbackAddr("127.0.0.1:18499") || isLoopbackAddr("0.0.0.0:18499") {
		t.Fatalf("loopback guard failed")
	}
}
