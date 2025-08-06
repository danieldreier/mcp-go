# Race Condition Fix Summary

## The Problem (1 line)
Multiple goroutines write to stdout concurrently without synchronization.

## The Code That Causes It
```go
// server/stdio.go lines 369-378
go func() {
    response := s.server.HandleMessage(ctx, rawMessage)
    if response != nil {
        s.writeResponse(response, writer) // <-- RACE: concurrent writes
    }
}()
```

## The Fix (3 lines)
```diff
func (s *StdioServer) writeResponse(response mcp.JSONRPCMessage, writer io.Writer) error {
    responseBytes, err := json.Marshal(response)
    if err != nil {
        return err
    }
    
+   // Lock the writer to prevent concurrent writes
+   stdioSessionInstance.mu.Lock()
+   defer stdioSessionInstance.mu.Unlock()
    
    if _, err := fmt.Fprintf(writer, "%s\n", responseBytes); err != nil {
        return err
    }
    return nil
}
```

## Why It Works
- Uses existing mutex (`stdioSessionInstance.mu`)
- Protects only the critical section (the actual write)
- Simple, correct, and minimal overhead

## Test It
```bash
# This would fail before the fix:
go test ./server -run TestWriteResponseRaceCondition -race
```

## Result
✅ No more lost responses
✅ No more corrupted JSON
✅ No more hanging clients