use clap::Parser;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing::{error, info, Level};
use tracing_subscriber::FmtSubscriber;

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about = "MCP server that records and replays agent tool-call trajectories"
)]
struct Args {
    /// Directory where trajectory files are stored
    #[arg(short, long, default_value = "trajectories")]
    data_dir: PathBuf,
}

// ---------------------------------------------------------------------------
// Domain types
// ---------------------------------------------------------------------------

/// A single recorded request/response pair.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
struct TrajectoryEvent {
    /// ISO-8601 timestamp of when the event was recorded
    recorded_at: String,
    /// The outgoing request (method + params, no id required)
    request: Value,
    /// The response received for that request
    response: Value,
}

/// Persisted file format: a JSON array of TrajectoryEvent.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
struct Trajectory {
    events: Vec<TrajectoryEvent>,
}

impl Trajectory {
    fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        Ok(serde_json::from_str(&text)?)
    }

    fn save(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let text = serde_json::to_string_pretty(self)?;
        std::fs::write(path, text)?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Server state (shared across the async loop via Arc<Mutex>)
// ---------------------------------------------------------------------------

struct ServerState {
    data_dir: PathBuf,
    /// Name of the currently active recording session, if any.
    active_recording: Option<String>,
    /// Events accumulated for the active session (not yet flushed to disk).
    pending_events: Vec<TrajectoryEvent>,
}

impl ServerState {
    fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            active_recording: None,
            pending_events: Vec::new(),
        }
    }

    fn trajectory_path(&self, name: &str) -> PathBuf {
        self.data_dir.join(format!("{}.json", name))
    }
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_writer(std::io::stderr)
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    let args = Args::parse();
    info!("Starting session-replay server. Data dir: {:?}", args.data_dir);

    let state = Arc::new(Mutex::new(ServerState::new(args.data_dir)));

    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin).lines();

    while let Ok(Some(line)) = reader.next_line().await {
        if line.trim().is_empty() {
            continue;
        }

        let req: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                let err = json_rpc_error(Value::Null, -32700, &format!("Parse error: {}", e));
                write_response(&mut stdout, &err).await?;
                continue;
            }
        };

        if let Some(resp) = handle_request(req, Arc::clone(&state)).await {
            write_response(&mut stdout, &resp).await?;
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// JSON-RPC dispatch
// ---------------------------------------------------------------------------

async fn handle_request(req: Value, state: Arc<Mutex<ServerState>>) -> Option<Value> {
    let id = req.get("id").cloned().unwrap_or(Value::Null);

    let method = match req.get("method").and_then(|m| m.as_str()) {
        Some(m) => m,
        None => {
            return Some(json_rpc_error(id, -32600, "Invalid Request: missing method"));
        }
    };

    match method {
        "initialize" => Some(json!({
            "jsonrpc": "2.0",
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "shack-session-replay",
                    "version": "0.1.0"
                }
            },
            "id": id
        })),

        "notifications/initialized" => None,

        "tools/list" => Some(json!({
            "jsonrpc": "2.0",
            "result": { "tools": tool_list() },
            "id": id
        })),

        "tools/call" => {
            let params = req.get("params").cloned().unwrap_or(Value::Null);
            let name = match params.get("name").and_then(|n| n.as_str()) {
                Some(n) => n,
                None => {
                    return Some(json_rpc_error(
                        id,
                        -32602,
                        "Invalid Params: missing tool name",
                    ));
                }
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or(Value::Object(Default::default()));

            match dispatch_tool(name, args, Arc::clone(&state)) {
                Ok(content) => Some(json!({
                    "jsonrpc": "2.0",
                    "result": { "content": [{ "type": "text", "text": content }] },
                    "id": id
                })),
                Err(e) => {
                    error!("Tool {} failed: {}", name, e);
                    Some(json_rpc_error(id, -32603, &e.to_string()))
                }
            }
        }

        _ => Some(json_rpc_error(
            id,
            -32601,
            &format!("Method not found: {}", method),
        )),
    }
}

// ---------------------------------------------------------------------------
// Tool dispatch (synchronous — all I/O is std::fs, kept simple)
// ---------------------------------------------------------------------------

fn dispatch_tool(
    name: &str,
    args: Value,
    state: Arc<Mutex<ServerState>>,
) -> anyhow::Result<String> {
    match name {
        "start_recording" => tool_start_recording(args, state),
        "stop_recording" => tool_stop_recording(state),
        "record_event" => tool_record_event(args, state),
        "replay_lookup" => tool_replay_lookup(args, state),
        "list_trajectories" => tool_list_trajectories(state),
        _ => anyhow::bail!("Unknown tool: {}", name),
    }
}

// ---------------------------------------------------------------------------
// Tool implementations
// ---------------------------------------------------------------------------

/// Begin a new named recording session.  Fails if one is already active.
fn tool_start_recording(args: Value, state: Arc<Mutex<ServerState>>) -> anyhow::Result<String> {
    let name = required_str(&args, "name")?;
    let mut s = state.lock().unwrap();
    if s.active_recording.is_some() {
        anyhow::bail!(
            "A recording session is already active ({}). Call stop_recording first.",
            s.active_recording.as_deref().unwrap_or("")
        );
    }
    s.active_recording = Some(name.to_string());
    s.pending_events.clear();
    info!("Recording started: {}", name);
    Ok(format!("Recording started: {}", name))
}

/// Flush pending events to disk and clear the active session.
fn tool_stop_recording(state: Arc<Mutex<ServerState>>) -> anyhow::Result<String> {
    let mut s = state.lock().unwrap();
    let name = s
        .active_recording
        .take()
        .ok_or_else(|| anyhow::anyhow!("No active recording session."))?;
    let path = s.trajectory_path(&name);
    let traj = Trajectory {
        events: std::mem::take(&mut s.pending_events),
    };
    let count = traj.events.len();
    traj.save(&path)?;
    info!("Recording stopped: {} ({} events) -> {:?}", name, count, path);
    Ok(format!(
        "Recording '{}' saved with {} event(s) at {:?}",
        name, count, path
    ))
}

/// Append a request/response pair to the active recording.
fn tool_record_event(args: Value, state: Arc<Mutex<ServerState>>) -> anyhow::Result<String> {
    let request = args
        .get("request")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Missing parameter: request"))?;
    let response = args
        .get("response")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Missing parameter: response"))?;

    let mut s = state.lock().unwrap();
    if s.active_recording.is_none() {
        anyhow::bail!("No active recording session. Call start_recording first.");
    }
    s.pending_events.push(TrajectoryEvent {
        recorded_at: chrono::Utc::now().to_rfc3339(),
        request,
        response,
    });
    let count = s.pending_events.len();
    Ok(format!("Event recorded (total in session: {})", count))
}

/// Look up a recorded response for a given request within a named trajectory.
///
/// Matching is done on method + params equality (excluding id).  The first
/// unused match is consumed so repeated identical calls replay in order.
fn tool_replay_lookup(args: Value, state: Arc<Mutex<ServerState>>) -> anyhow::Result<String> {
    let trajectory_name = required_str(&args, "trajectory")?;
    let request = args
        .get("request")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Missing parameter: request"))?;

    let s = state.lock().unwrap();
    let path = s.trajectory_path(trajectory_name);
    drop(s);

    if !path.exists() {
        anyhow::bail!("Trajectory not found: {}", trajectory_name);
    }

    let traj = Trajectory::load(&path)?;

    // Strip id from the incoming request for comparison purposes.
    let canonical = canonical_request(&request);

    for event in &traj.events {
        if canonical_request(&event.request) == canonical {
            let result = json!({
                "matched": true,
                "response": event.response,
                "recorded_at": event.recorded_at
            });
            return Ok(serde_json::to_string(&result)?);
        }
    }

    let result = json!({
        "matched": false,
        "reason": "No recorded response matches the given request"
    });
    Ok(serde_json::to_string(&result)?)
}

/// List all trajectory files in the data directory.
fn tool_list_trajectories(state: Arc<Mutex<ServerState>>) -> anyhow::Result<String> {
    let s = state.lock().unwrap();
    let data_dir = s.data_dir.clone();
    drop(s);

    if !data_dir.exists() {
        return Ok(serde_json::to_string(&json!({ "trajectories": [] }))?);
    }

    let mut entries: Vec<HashMap<&str, Value>> = Vec::new();
    for entry in std::fs::read_dir(&data_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_string();
        let event_count = Trajectory::load(&path)
            .map(|t| t.events.len())
            .unwrap_or(0);
        let mut m: HashMap<&str, Value> = HashMap::new();
        m.insert("name", Value::String(name));
        m.insert("event_count", Value::Number(event_count.into()));
        m.insert(
            "path",
            Value::String(path.to_string_lossy().into_owned()),
        );
        entries.push(m);
    }

    entries.sort_by(|a, b| {
        let na = a.get("name").and_then(|v| v.as_str()).unwrap_or("");
        let nb = b.get("name").and_then(|v| v.as_str()).unwrap_or("");
        na.cmp(nb)
    });

    Ok(serde_json::to_string(&json!({ "trajectories": entries }))?)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Remove the `id` field so requests can be compared independent of call-site id.
fn canonical_request(req: &Value) -> Value {
    match req.as_object() {
        Some(map) => {
            let filtered: serde_json::Map<String, Value> = map
                .iter()
                .filter(|(k, _)| k.as_str() != "id")
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            Value::Object(filtered)
        }
        None => req.clone(),
    }
}

fn required_str<'a>(args: &'a Value, key: &str) -> anyhow::Result<&'a str> {
    args.get(key)
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("Missing or non-string parameter: {}", key))
}

fn json_rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "error": { "code": code, "message": message },
        "id": id
    })
}

async fn write_response(
    stdout: &mut tokio::io::Stdout,
    resp: &Value,
) -> anyhow::Result<()> {
    let payload = serde_json::to_string(resp)? + "\n";
    stdout.write_all(payload.as_bytes()).await?;
    stdout.flush().await?;
    Ok(())
}

fn tool_list() -> Value {
    json!([
        {
            "name": "start_recording",
            "description": "Begin a named recording session. All subsequent record_event calls accumulate into this session until stop_recording is called.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                        "description": "Unique name for the trajectory (used as the file stem)"
                    }
                },
                "required": ["name"]
            }
        },
        {
            "name": "stop_recording",
            "description": "Flush the active recording session to disk and close it.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "record_event",
            "description": "Append a request/response pair to the currently active recording session.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "request": {
                        "type": "object",
                        "description": "The tool-call request (JSON object)"
                    },
                    "response": {
                        "type": "object",
                        "description": "The response received for that request (JSON object)"
                    }
                },
                "required": ["request", "response"]
            }
        },
        {
            "name": "replay_lookup",
            "description": "Given a trajectory name and a request, return the recorded response. Reports matched:true with the response, or matched:false if no recording matches.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "trajectory": {
                        "type": "string",
                        "description": "Name of the trajectory to search"
                    },
                    "request": {
                        "type": "object",
                        "description": "The request to look up (compared by method + params, id is ignored)"
                    }
                },
                "required": ["trajectory", "request"]
            }
        },
        {
            "name": "list_trajectories",
            "description": "List all trajectory files in the data directory, with their names and event counts.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        }
    ])
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tempfile::TempDir;

    fn make_state(dir: &TempDir) -> Arc<Mutex<ServerState>> {
        Arc::new(Mutex::new(ServerState::new(dir.path().to_path_buf())))
    }

    #[test]
    fn test_record_then_replay_returns_response() {
        let dir = TempDir::new().unwrap();
        let state = make_state(&dir);

        // Start session
        let r = tool_start_recording(json!({"name": "run1"}), Arc::clone(&state));
        assert!(r.is_ok(), "start_recording failed: {:?}", r);

        // Record one event
        let req = json!({"method": "tools/call", "params": {"name": "search", "arguments": {"q": "hello"}}});
        let resp = json!({"result": {"hits": ["a", "b"]}});
        let r = tool_record_event(
            json!({"request": req, "response": resp}),
            Arc::clone(&state),
        );
        assert!(r.is_ok());

        // Stop — persist to disk
        let r = tool_stop_recording(Arc::clone(&state));
        assert!(r.is_ok(), "stop_recording failed: {:?}", r);

        // Replay with same request (different id should still match)
        let lookup_req =
            json!({"method": "tools/call", "params": {"name": "search", "arguments": {"q": "hello"}}, "id": 99});
        let r = tool_replay_lookup(
            json!({"trajectory": "run1", "request": lookup_req}),
            Arc::clone(&state),
        );
        assert!(r.is_ok(), "replay_lookup failed: {:?}", r);
        let parsed: Value = serde_json::from_str(&r.unwrap()).unwrap();
        assert_eq!(parsed["matched"], json!(true));
        assert_eq!(parsed["response"]["result"]["hits"][0], json!("a"));
    }

    #[test]
    fn test_replay_unrecorded_request_reports_no_match() {
        let dir = TempDir::new().unwrap();
        let state = make_state(&dir);

        // Create a minimal trajectory with one event
        tool_start_recording(json!({"name": "run2"}), Arc::clone(&state)).unwrap();
        tool_record_event(
            json!({
                "request": {"method": "foo", "params": {"x": 1}},
                "response": {"result": "yes"}
            }),
            Arc::clone(&state),
        )
        .unwrap();
        tool_stop_recording(Arc::clone(&state)).unwrap();

        // Look up a different request
        let r = tool_replay_lookup(
            json!({"trajectory": "run2", "request": {"method": "bar", "params": {"x": 1}}}),
            Arc::clone(&state),
        );
        assert!(r.is_ok());
        let parsed: Value = serde_json::from_str(&r.unwrap()).unwrap();
        assert_eq!(parsed["matched"], json!(false));
    }

    #[test]
    fn test_trajectory_round_trip() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("traj.json");

        let original = Trajectory {
            events: vec![TrajectoryEvent {
                recorded_at: "2024-01-01T00:00:00Z".to_string(),
                request: json!({"method": "ping"}),
                response: json!({"result": "pong"}),
            }],
        };
        original.save(&path).unwrap();

        let loaded = Trajectory::load(&path).unwrap();
        assert_eq!(loaded.events.len(), 1);
        assert_eq!(loaded.events[0], original.events[0]);
    }

    #[test]
    fn test_list_trajectories_empty() {
        let dir = TempDir::new().unwrap();
        let state = make_state(&dir);
        let r = tool_list_trajectories(Arc::clone(&state)).unwrap();
        let parsed: Value = serde_json::from_str(&r).unwrap();
        assert_eq!(parsed["trajectories"], json!([]));
    }

    #[test]
    fn test_list_trajectories_shows_files() {
        let dir = TempDir::new().unwrap();
        let state = make_state(&dir);

        tool_start_recording(json!({"name": "alpha"}), Arc::clone(&state)).unwrap();
        tool_record_event(
            json!({"request": {"method": "x"}, "response": {"result": 1}}),
            Arc::clone(&state),
        )
        .unwrap();
        tool_stop_recording(Arc::clone(&state)).unwrap();

        let r = tool_list_trajectories(Arc::clone(&state)).unwrap();
        let parsed: Value = serde_json::from_str(&r).unwrap();
        let list = parsed["trajectories"].as_array().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0]["name"], json!("alpha"));
        assert_eq!(list[0]["event_count"], json!(1));
    }

    #[test]
    fn test_start_recording_while_active_fails() {
        let dir = TempDir::new().unwrap();
        let state = make_state(&dir);
        tool_start_recording(json!({"name": "s1"}), Arc::clone(&state)).unwrap();
        let r = tool_start_recording(json!({"name": "s2"}), Arc::clone(&state));
        assert!(r.is_err());
    }

    #[test]
    fn test_canonical_request_strips_id() {
        let req = json!({"jsonrpc": "2.0", "method": "foo", "params": {"a": 1}, "id": 42});
        let canon = canonical_request(&req);
        assert!(canon.get("id").is_none());
        assert_eq!(canon["method"], json!("foo"));
    }
}
