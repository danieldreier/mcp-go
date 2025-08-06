package server

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"testing"
)

// TestWriteResponseRaceCondition demonstrates the race condition and verifies the fix
func TestWriteResponseRaceCondition(t *testing.T) {
	// Create a pipe to capture writes
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	
	// Create stdio server
	server := NewMCPServer("test", "1.0.0")
	stdioServer := NewStdioServer(server)
	
	// Capture all responses
	responses := make([]string, 0)
	var responsesMu sync.Mutex
	done := make(chan struct{})
	
	// Reader goroutine
	go func() {
		scanner := bufio.NewScanner(r)
		for scanner.Scan() {
			responsesMu.Lock()
			responses = append(responses, scanner.Text())
			responsesMu.Unlock()
		}
		close(done)
	}()
	
	// Without the mutex fix, this would trigger a race condition
	// Multiple goroutines writing to the same io.Writer concurrently
	var wg sync.WaitGroup
	numWrites := 100
	
	for i := 0; i < numWrites; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			
			// Create a JSON-RPC response
			response := map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      id,
				"result": map[string]interface{}{
					"content": []map[string]interface{}{
						{
							"type": "text",
							"text": fmt.Sprintf("Response from goroutine %d", id),
						},
					},
				},
			}
			
			// This would race without the mutex protection
			if err := stdioServer.writeResponse(response, w); err != nil {
				t.Errorf("Write failed: %v", err)
			}
		}(i)
	}
	
	// Wait for all writes to complete
	wg.Wait()
	w.Close()
	
	// Wait for reader to finish
	<-done
	
	// Verify all responses were received
	responsesMu.Lock()
	defer responsesMu.Unlock()
	
	if len(responses) != numWrites {
		t.Fatalf("Lost responses due to race condition: got %d, expected %d", len(responses), numWrites)
	}
	
	// Verify each response is valid JSON
	seenIDs := make(map[int]bool)
	for _, resp := range responses {
		var msg map[string]interface{}
		if err := json.Unmarshal([]byte(resp), &msg); err != nil {
			t.Errorf("Corrupted response (race condition): %v", err)
			continue
		}
		
		// Check ID
		if id, ok := msg["id"].(float64); ok {
			seenIDs[int(id)] = true
		}
	}
	
	// Verify no duplicate or missing IDs
	if len(seenIDs) != numWrites {
		t.Errorf("Missing or duplicate responses: got %d unique IDs, expected %d", len(seenIDs), numWrites)
	}
	
	t.Logf("Successfully handled %d concurrent writes without race condition", numWrites)
}

// TestRaceDetectorPasses verifies the fix passes go test -race
func TestRaceDetectorPasses(t *testing.T) {
	// This test will fail with -race flag if the mutex is removed
	// It simulates the exact pattern that causes the race
	
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	
	server := NewMCPServer("test", "1.0.0")
	stdioServer := NewStdioServer(server)
	
	// Simulate concurrent tool call processing
	// This mimics what happens at stdio.go:371
	var wg sync.WaitGroup
	
	for i := 0; i < 10; i++ {
		wg.Add(1)
		// This goroutine pattern matches the actual code
		go func(id int) {
			defer wg.Done()
			response := map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      id,
			}
			stdioServer.writeResponse(response, w)
		}(i)
	}
	
	wg.Wait()
	w.Close()
	
	// With the fix: PASS
	// Without the fix: FAIL with "WARNING: DATA RACE"
}