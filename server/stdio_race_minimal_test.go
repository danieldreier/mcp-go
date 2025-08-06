package server

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

// TestMinimalRaceDemo shows the exact race condition in the simplest form
func TestMinimalRaceDemo(t *testing.T) {
	// This test demonstrates the race condition that exists when
	// multiple goroutines write to the same io.Writer concurrently
	
	// Before fix: Multiple goroutines call writeResponse like this:
	//   go func() {
	//       stdioServer.writeResponse(response, writer) // RACE!
	//   }()
	
	// After fix: writeResponse uses mutex internally:
	//   stdioSessionInstance.mu.Lock()
	//   defer stdioSessionInstance.mu.Unlock()
	//   fmt.Fprintf(writer, "%s\n", responseBytes)
	
	var buf bytes.Buffer
	server := NewMCPServer("test", "1.0.0")
	stdioServer := NewStdioServer(server)
	
	// Launch 50 concurrent writes
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			msg := map[string]interface{}{"id": id}
			stdioServer.writeResponse(msg, &buf)
		}(i)
	}
	
	wg.Wait()
	
	// Count newlines to verify all writes completed
	lines := bytes.Count(buf.Bytes(), []byte("\n"))
	if lines != 50 {
		t.Errorf("Race condition: expected 50 lines, got %d", lines)
	}
}

// Example_raceConditionIllustration shows what happens WITHOUT the fix
func Example_raceConditionIllustration() {
	// WITHOUT mutex protection in writeResponse:
	//
	// Thread 1: fmt.Fprintf(w, "%s\n", response1Bytes)
	//           writes: {"id":1,"res
	// Thread 2: fmt.Fprintf(w, "%s\n", response2Bytes)  
	//           writes: {"id":2,"result":"ok"}\n
	// Thread 1: continues: ult":"data"}\n
	//
	// Result: {"id":1,"res{"id":2,"result":"ok"}\nult":"data"}\n
	//         ^^^^^^^^^^^^^^ CORRUPTED JSON ^^^^^^^^^^^^^^
	//
	// WITH mutex protection:
	// Thread 1: Lock, write complete response, Unlock
	// Thread 2: Lock (waits), write complete response, Unlock
	// Result: {"id":1,"result":"data"}\n{"id":2,"result":"ok"}\n
	//         ^^^^^ VALID JSON ^^^^^
	
	fmt.Println("See comments for race condition example")
	// Output: See comments for race condition example
}