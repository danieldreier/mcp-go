# Fix: Stdio Writer Race Condition

## Problem

The MCP stdio server has a race condition where multiple goroutines can write to stdout concurrently without synchronization. This occurs when processing tool calls concurrently, as shown in `server/stdio.go` lines 369-378:

```go
if json.Unmarshal(rawMessage, &baseMessage) == nil && baseMessage.Method == "tools/call" {
    // Process tool calls concurrently to avoid blocking on sampling requests
    go func() {
        response := s.server.HandleMessage(ctx, rawMessage)
        if response != nil {
            if err := s.writeResponse(response, writer); err != nil {
                s.errLogger.Printf("Error writing tool response: %v", err)
            }
        }
    }()
    return nil
}
```

Multiple goroutines call `writeResponse` which writes directly to stdout without any mutex protection, causing potential response corruption or loss.

## Symptoms

- Tool call responses can be interleaved or lost
- Clients may hang waiting for responses that never arrive
- Most commonly seen with the `kill` operation in test suites
- Race detector reports concurrent writes to the same io.Writer

## Solution

The fix adds mutex protection to the `writeResponse` method using the existing `stdioSessionInstance.mu` mutex:

```go
func (s *StdioServer) writeResponse(
    response mcp.JSONRPCMessage,
    writer io.Writer,
) error {
    responseBytes, err := json.Marshal(response)
    if err != nil {
        return err
    }

    // Lock the writer to prevent concurrent writes
    // This fixes the race condition where multiple goroutines
    // processing tool calls can write to stdout simultaneously
    stdioSessionInstance.mu.Lock()
    defer stdioSessionInstance.mu.Unlock()

    // Write response followed by newline
    if _, err := fmt.Fprintf(writer, "%s\n", responseBytes); err != nil {
        return err
    }

    return nil
}
```

## Testing

The fix includes comprehensive tests in `server/stdio_race_test.go` and `server/stdio_race_fixed_test.go`:

1. **Reproduction test**: Documents the race condition
2. **Concurrent tool calls test**: Verifies 50 concurrent tool calls all receive responses
3. **Stress test**: Multiple iterations with different response patterns
4. **Race detector test**: Confirms no races are detected with `-race` flag

Run tests with:
```bash
go test ./server -v -run TestStdio -race
```

## Impact

- Minimal performance impact due to mutex overhead
- Ensures all responses are delivered correctly
- Prevents client hangs and timeouts
- Makes the stdio transport reliable for concurrent operations

## Compatibility

This fix maintains full backward compatibility. The only change is adding thread safety to an internal method.