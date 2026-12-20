//go:build js

// Browser WASM entrypoint for tradoor's Lighter signer (`tradoorLighter(json) -> json`).
// Shared signing core lives in signer.go.
package main

import (
	"encoding/json"
	"fmt"
	"syscall/js"
)

func main() {
	js.Global().Set("tradoorLighter", js.FuncOf(func(this js.Value, args []js.Value) (result any) {
		reply := func(v map[string]any) string {
			b, _ := json.Marshal(v)
			return string(b)
		}
		defer func() {
			if p := recover(); p != nil {
				result = reply(map[string]any{"error": fmt.Sprintf("panic: %v", p)})
			}
		}()
		if len(args) != 1 {
			return reply(map[string]any{"error": "one argument: the request as JSON"})
		}
		var r request
		if err := json.Unmarshal([]byte(args[0].String()), &r); err != nil {
			return reply(map[string]any{"error": err.Error()})
		}
		res, err := handle(r)
		if err != nil {
			return reply(map[string]any{"error": err.Error()})
		}
		return reply(res)
	}))
	select {}
}
