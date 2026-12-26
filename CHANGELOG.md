# Changelog

## 0.2.0

The file format is unchanged. Inboxes written by 0.1.x still load.

Changed behaviour:

- `FileTransport::receive` returns an `Err` for each refused line instead of skipping it without notice. The next call carries on.
- Messages over `MAX_MESSAGE_BYTES` (16 MiB) are refused by the file and stdio transports.
- `MemoryTransport::poll` now waits up to the timeout.
- `FileTransport::new` refuses a path that is not a regular file.
- A shortened inbox is reported, then read from the start.

Fixed:

- Many bad lines in a row no longer overflow the stack.
- A line that is still being written is left for later instead of being dropped.
- A non-UTF-8 line no longer blocks the inbox.
- `send` starts on a new line if the file ends inside one.
- A broadcast goes on past a failing shell. `receive_any` skips closed transports.
- A stream cut inside a frame header is an error.
- A very large TTL no longer overflows.

Added: `MAX_MESSAGE_BYTES`, `FileTransport::set_cursor`.

Documented: the cursor is not kept across restarts, `StdioTransport::poll` has no timeout, and priority does not change delivery order.
