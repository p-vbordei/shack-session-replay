/// End-to-end integration tests for shack-session-replay.
///
/// Each test spawns the compiled binary over stdio, sends newline-delimited
/// JSON-RPC 2.0 requests, closes stdin, captures stdout, and asserts on the
/// parsed responses.  A unique temporary directory is used per test run for
/// trajectory storage.
use serde_json::{json, Value};
use std::io::Write;
use std::process::{Command, Stdio};
use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Helper
// ---------------------------------------------------------------------------

struct Session {
    _tmp: TempDir,
    stdout_lines: Vec<Value>,
}

fn run(requests: &[Value]) -> Session {
    let tmp = TempDir::new().expect("failed to create temp dir");
    let data_dir = tmp.path().to_str().expect("non-utf8 temp path");

    let binary = env!("CARGO_BIN_EXE_shack-session-replay");

    let mut child = Command::new(binary)
        .arg("--data-dir")
        .arg(data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null()) // suppress info logs in test output
        .spawn()
        .expect("failed to spawn binary");

    // Write all requests to stdin then close it.
    {
        let stdin = child.stdin.as_mut().expect("stdin not captured");
        for req in requests {
            let mut line = serde_json::to_string(req).expect("serialize");
            line.push('\n');
            stdin.write_all(line.as_bytes()).expect("write stdin");
        }
    } // stdin is closed here (dropped)

    let output = child.wait_with_output().expect("wait_with_output failed");
    assert!(
        output.status.success(),
        "binary exited with non-zero status: {}",
        output.status
    );

    let stdout = String::from_utf8(output.stdout).expect("non-utf8 stdout");
    let stdout_lines: Vec<Value> = stdout
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("stdout line is not valid JSON"))
        .collect();

    Session {
        _tmp: tmp,
        stdout_lines,
    }
}

// ---------------------------------------------------------------------------
// (a) initialize returns protocolVersion and serverInfo
// ---------------------------------------------------------------------------

#[test]
fn test_initialize() {
    let session = run(&[json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {}
    })]);

    assert_eq!(session.stdout_lines.len(), 1);
    let resp = &session.stdout_lines[0];
    assert_eq!(resp["id"], json!(1));
    assert!(resp.get("result").is_some(), "expected result field");
    assert!(
        resp["result"]["protocolVersion"].is_string(),
        "missing protocolVersion"
    );
    let server_info = &resp["result"]["serverInfo"];
    assert!(server_info["name"].is_string(), "missing serverInfo.name");
    assert!(
        server_info["version"].is_string(),
        "missing serverInfo.version"
    );
}

// ---------------------------------------------------------------------------
// (b) tools/list returns the expected tool names
// ---------------------------------------------------------------------------

#[test]
fn test_tools_list() {
    let session = run(&[json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {}
    })]);

    assert_eq!(session.stdout_lines.len(), 1);
    let resp = &session.stdout_lines[0];
    assert_eq!(resp["id"], json!(2));

    let tools = resp["result"]["tools"]
        .as_array()
        .expect("tools should be an array");

    let names: Vec<&str> = tools
        .iter()
        .map(|t| t["name"].as_str().expect("tool name should be a string"))
        .collect();

    for expected in &[
        "start_recording",
        "stop_recording",
        "record_event",
        "replay_lookup",
        "list_trajectories",
    ] {
        assert!(
            names.contains(expected),
            "tool '{}' not found in tools/list; got {:?}",
            expected,
            names
        );
    }
}

// ---------------------------------------------------------------------------
// (c) Full record → replay round-trip
// ---------------------------------------------------------------------------

#[test]
fn test_record_and_replay_round_trip() {
    let sample_request = json!({
        "method": "tools/call",
        "params": {"name": "weather", "arguments": {"city": "Paris"}}
    });
    let sample_response = json!({
        "result": {"temperature": 22, "unit": "C"}
    });

    let requests = vec![
        // 1. start_recording
        json!({
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": {
                "name": "start_recording",
                "arguments": {"name": "my_traj"}
            }
        }),
        // 2. record_event
        json!({
            "jsonrpc": "2.0", "id": 11, "method": "tools/call",
            "params": {
                "name": "record_event",
                "arguments": {
                    "request": sample_request,
                    "response": sample_response
                }
            }
        }),
        // 3. stop_recording
        json!({
            "jsonrpc": "2.0", "id": 12, "method": "tools/call",
            "params": {"name": "stop_recording", "arguments": {}}
        }),
        // 4. replay_lookup — same request, id differs (should still match)
        json!({
            "jsonrpc": "2.0", "id": 13, "method": "tools/call",
            "params": {
                "name": "replay_lookup",
                "arguments": {
                    "trajectory": "my_traj",
                    "request": {
                        "id": 999,
                        "method": "tools/call",
                        "params": {"name": "weather", "arguments": {"city": "Paris"}}
                    }
                }
            }
        }),
        // 5. replay_lookup — unrecorded request (should NOT match)
        json!({
            "jsonrpc": "2.0", "id": 14, "method": "tools/call",
            "params": {
                "name": "replay_lookup",
                "arguments": {
                    "trajectory": "my_traj",
                    "request": {
                        "method": "tools/call",
                        "params": {"name": "weather", "arguments": {"city": "Tokyo"}}
                    }
                }
            }
        }),
    ];

    let session = run(&requests);
    assert_eq!(
        session.stdout_lines.len(),
        5,
        "expected 5 responses, got {}",
        session.stdout_lines.len()
    );

    // Responses 0-2: start, record, stop — all must be result (no error)
    for (i, resp) in session.stdout_lines[..3].iter().enumerate() {
        assert!(
            resp.get("error").is_none(),
            "response {} contained an error: {}",
            i,
            resp
        );
        assert!(resp.get("result").is_some(), "response {} missing result", i);
    }

    // Response 3: replay_lookup for the recorded request → matched: true
    let replay_resp = &session.stdout_lines[3];
    assert!(
        replay_resp.get("error").is_none(),
        "replay_lookup errored: {}",
        replay_resp
    );
    let text = replay_resp["result"]["content"][0]["text"]
        .as_str()
        .expect("text content expected");
    let lookup: Value = serde_json::from_str(text).expect("lookup result should be JSON");
    assert_eq!(
        lookup["matched"],
        json!(true),
        "expected matched:true, got: {}",
        lookup
    );
    assert_eq!(
        lookup["response"]["result"]["temperature"],
        json!(22),
        "unexpected recorded response: {}",
        lookup
    );

    // Response 4: replay_lookup for unrecorded request → matched: false
    let no_match_resp = &session.stdout_lines[4];
    assert!(
        no_match_resp.get("error").is_none(),
        "replay_lookup (no match) errored: {}",
        no_match_resp
    );
    let text2 = no_match_resp["result"]["content"][0]["text"]
        .as_str()
        .expect("text content expected");
    let lookup2: Value = serde_json::from_str(text2).expect("lookup result should be JSON");
    assert_eq!(
        lookup2["matched"],
        json!(false),
        "expected matched:false for unrecorded request, got: {}",
        lookup2
    );
}

// ---------------------------------------------------------------------------
// (d) Unknown method returns JSON-RPC error -32601
// ---------------------------------------------------------------------------

#[test]
fn test_unknown_method_returns_error() {
    let session = run(&[json!({
        "jsonrpc": "2.0",
        "id": 99,
        "method": "no_such_method",
        "params": {}
    })]);

    assert_eq!(session.stdout_lines.len(), 1);
    let resp = &session.stdout_lines[0];
    assert_eq!(resp["id"], json!(99));
    assert!(
        resp.get("result").is_none(),
        "expected no result for unknown method"
    );
    let error = resp.get("error").expect("expected error field");
    assert_eq!(
        error["code"],
        json!(-32601),
        "expected error code -32601, got: {}",
        error
    );
}
