# shack-session-replay

An MCP server that records agent tool-call trajectories and replays recorded responses for deterministic regression testing.

It is part of the Shack suite of MCP servers and speaks JSON-RPC 2.0 over stdio (STDOUT carries only protocol messages; all logs go to STDERR).

## What it does

- Records outgoing tool-call requests and their responses into named trajectory files on disk.
- Replays recorded responses for a given request, enabling deterministic regression testing without live backends.
- Matches replay lookups by method and params (request `id` is ignored), so the same logical call always resolves to the same recorded response.
- Trajectories are stored as plain JSON files, one file per named session.

## MCP tools

| Tool | Description |
|---|---|
| `start_recording` | Begin a named recording session. Subsequent `record_event` calls accumulate into this session until `stop_recording` is called. |
| `stop_recording` | Flush the active recording session to disk and close it. |
| `record_event` | Append a request/response pair to the currently active recording session. |
| `replay_lookup` | Given a trajectory name and a request, return the recorded response (`matched: true`) or report no match (`matched: false`). |
| `list_trajectories` | List all trajectory files in the data directory, with their names and event counts. |

## Build

```sh
cargo build --release -p shack-session-replay
```

## Run

```sh
./target/release/shack-session-replay --data-dir /path/to/trajectories
```

The `--data-dir` flag (short: `-d`) sets the directory where trajectory JSON files are stored. It defaults to `trajectories` relative to the working directory. The server reads JSON-RPC 2.0 requests from stdin, one per line, and writes responses to stdout.

## Tests

```sh
cargo test -p shack-session-replay
```

The test suite includes unit tests covering the core record/replay logic, trajectory persistence, and error handling, plus an end-to-end integration test (`tests/e2e.rs`) that spawns the compiled binary over stdio and exercises the full JSON-RPC protocol flow.
