package server

import (
	"bytes"
	"sync"
	"testing"
)

// TestConcurrentWrites verifies the race condition fix
func TestConcurrentWrites(t *testing.T) {
	var buf bytes.Buffer
	srv := NewStdioServer(NewMCPServer("", ""))
	
	// Without fix: concurrent writes to io.Writer cause corruption
	// With fix: mutex in writeResponse prevents the race
	var wg sync.WaitGroup
	wg.Add(10)
	for i := 0; i < 10; i++ {
		go func() {
			srv.writeResponse("test", &buf) // Used to race here
			wg.Done()
		}()
	}
	wg.Wait()
	
	// Verify all 10 writes completed (no lost data)
	if lines := bytes.Count(buf.Bytes(), []byte("\n")); lines != 10 {
		t.Errorf("Race detected: got %d lines, want 10", lines)
	}
}

// To see the race without the fix:
// 1. Remove these lines from writeResponse():
//    stdioSessionInstance.mu.Lock()
//    defer stdioSessionInstance.mu.Unlock()
// 2. Run: go test -race
// 3. See: WARNING: DATA RACE