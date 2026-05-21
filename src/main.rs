use clap::{Parser, ValueEnum};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing::{info, error, Level};
use tracing_subscriber::FmtSubscriber;
use serde::{Serialize, Deserialize};
use serde_json::{Value, json};
use std::path::Path;
use tokio::sync::mpsc;

#[derive(Parser, Debug)]
#[command(author, version, about = "Shack MCP Session Recorder & Replayer")]
struct Args {
    #[arg(short, long, value_enum, default_value_t = Mode::Record)]
    mode: Mode,

    #[arg(short, long, default_value = "session-trace.jsonl")]
    trace: String,

    /// Command and arguments to run when recording
    #[arg(last = true)]
    command: Vec<String>,
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Record,
    Replay,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct TraceLine {
    direction: String, // "client_to_server" or "server_to_client"
    timestamp: String,
    payload: Value,
}

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    // Configure tracing to write to STDERR
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_writer(std::io::stderr)
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .expect("setting default subscriber failed");

    let args = Args::parse();

    match args.mode {
        Mode::Record => {
            if args.command.is_empty() {
                return Err(anyhow::anyhow!("Record mode requires a downstream command to spawn (separated by '--')."));
            }
            run_record(args).await?;
        }
        Mode::Replay => {
            run_replay(args).await?;
        }
    }

    Ok(())
}

async fn run_record(args: Args) -> Result<(), anyhow::Error> {
    info!("Starting recording session. Trace file: {}", args.trace);
    info!("Downstream command: {:?}", args.command);

    // Open trace file
    let trace_file = tokio::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&args.trace)
        .await?;
    let mut trace_writer = tokio::io::BufWriter::new(trace_file);

    // Spawn child
    let mut child = tokio::process::Command::new(&args.command[0])
        .args(&args.command[1..])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit()) // pass stderr through directly
        .spawn()?;

    let mut child_in = child.stdin.take().ok_or_else(|| anyhow::anyhow!("Failed to open child stdin"))?;
    let child_out = child.stdout.take().ok_or_else(|| anyhow::anyhow!("Failed to open child stdout"))?;

    let (tx, mut rx) = mpsc::channel::<TraceLine>(100);

    // Task: Writer task for trace log
    let write_task = tokio::spawn(async move {
        while let Some(line) = rx.recv().await {
            let serialized = match serde_json::to_string(&line) {
                Ok(s) => s,
                Err(e) => {
                    error!("Failed to serialize trace line: {}", e);
                    continue;
                }
            };
            if let Err(e) = trace_writer.write_all(format!("{}\n", serialized).as_bytes()).await {
                error!("Failed to write trace line to file: {}", e);
            }
            let _ = trace_writer.flush().await;
        }
    });

    // Parent/Client stdin and stdout
    let client_in = tokio::io::stdin();
    let mut client_out = tokio::io::stdout();

    let tx_in = tx.clone();
    // Task: Client -> Downstream
    let client_to_downstream = tokio::spawn(async move {
        let mut reader = BufReader::new(client_in).lines();
        while let Ok(Some(line)) = reader.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(&line) {
                let trace = TraceLine {
                    direction: "client_to_server".to_string(),
                    timestamp: chrono::Utc::now().to_rfc3339(),
                    payload: val,
                };
                let _ = tx_in.send(trace).await;
            }
            if let Err(e) = child_in.write_all(format!("{}\n", line).as_bytes()).await {
                error!("Error writing to child: {}", e);
                break;
            }
            let _ = child_in.flush().await;
        }
    });

    let tx_out = tx.clone();
    // Task: Downstream -> Client
    let downstream_to_client = tokio::spawn(async move {
        let mut reader = BufReader::new(child_out).lines();
        while let Ok(Some(line)) = reader.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(&line) {
                let trace = TraceLine {
                    direction: "server_to_client".to_string(),
                    timestamp: chrono::Utc::now().to_rfc3339(),
                    payload: val,
                };
                let _ = tx_out.send(trace).await;
            }
            if let Err(e) = client_out.write_all(format!("{}\n", line).as_bytes()).await {
                error!("Error writing to client: {}", e);
                break;
            }
            let _ = client_out.flush().await;
        }
    });

    // Wait for the channels or child to terminate
    let _ = child.wait().await;
    let _ = client_to_downstream.await;
    let _ = downstream_to_client.await;
    
    // Close writer task
    drop(tx);
    let _ = write_task.await;

    info!("Recording complete.");
    Ok(())
}

struct MatchRecord {
    request: Value,
    response: Value,
    used: bool,
}

async fn run_replay(args: Args) -> Result<(), anyhow::Error> {
    info!("Starting replay session. Reading trace: {}", args.trace);

    if !Path::new(&args.trace).exists() {
        return Err(anyhow::anyhow!("Trace file not found: {}", args.trace));
    }

    let file = tokio::fs::File::open(&args.trace).await?;
    let mut reader = BufReader::new(file).lines();

    let mut traces: Vec<TraceLine> = Vec::new();
    while let Ok(Some(line)) = reader.next_line().await {
        if line.trim().is_empty() {
            continue;
        }
        if let Ok(trace) = serde_json::from_str::<TraceLine>(&line) {
            traces.push(trace);
        }
    }

    info!("Loaded {} trace lines.", traces.len());

    // Pair request-response
    let mut paired_records: Vec<MatchRecord> = Vec::new();
    let mut pending_requests: Vec<Value> = Vec::new();

    for t in traces {
        if t.direction == "client_to_server" {
            // Is it a request?
            if t.payload.get("method").is_some() {
                pending_requests.push(t.payload);
            }
        } else if t.direction == "server_to_client" {
            // Is it a response to an active request?
            if let Some(id) = t.payload.get("id") {
                if !id.is_null() {
                    // Try to find matching pending request with the same ID
                    if let Some(pos) = pending_requests.iter().position(|r| r.get("id") == Some(id)) {
                        let req = pending_requests.remove(pos);
                        paired_records.push(MatchRecord {
                            request: req,
                            response: t.payload,
                            used: false,
                        });
                    }
                }
            }
        }
    }

    info!("Paired {} request-response transactions.", paired_records.len());

    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin).lines();

    while let Ok(Some(line)) = reader.next_line().await {
        if line.trim().is_empty() {
            continue;
        }

        let incoming_req: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                let err_resp = json!({
                    "jsonrpc": "2.0",
                    "error": { "code": -32700, "message": format!("Parse error: {}", e) },
                    "id": null
                });
                let payload = serde_json::to_string(&err_resp)? + "\n";
                stdout.write_all(payload.as_bytes()).await?;
                stdout.flush().await?;
                continue;
            }
        };

        // Determine request details for matching
        let incoming_method = incoming_req.get("method").and_then(|v| v.as_str());
        let incoming_id = incoming_req.get("id");

        if incoming_method.is_none() {
            // Probably a response or notification we don't replay
            continue;
        }

        let incoming_method = incoming_method.unwrap();

        // Perform matching
        let mut matched_response: Option<Value> = None;

        // 1. Look for exact parameter match (excluding id) that hasn't been used yet
        for record in &mut paired_records {
            if !record.used {
                if record.request.get("method").and_then(|v| v.as_str()) == Some(incoming_method) {
                    if compare_params(record.request.get("params"), incoming_req.get("params")) {
                        record.used = true;
                        matched_response = Some(record.response.clone());
                        break;
                    }
                }
            }
        }

        // 2. Fallback: Search all records (even used ones) if no unused match is found
        if matched_response.is_none() {
            for record in &paired_records {
                if record.request.get("method").and_then(|v| v.as_str()) == Some(incoming_method) {
                    if compare_params(record.request.get("params"), incoming_req.get("params")) {
                        matched_response = Some(record.response.clone());
                        break;
                    }
                }
            }
        }

        let response = match matched_response {
            Some(mut resp) => {
                // Adjust ID to match incoming request
                if let Some(id_val) = incoming_id {
                    if let Some(obj) = resp.as_object_mut() {
                        obj.insert("id".to_string(), id_val.clone());
                    }
                }
                resp
            }
            None => {
                // Standard method not found error
                json!({
                    "jsonrpc": "2.0",
                    "error": {
                        "code": -32601,
                        "message": format!("No matching trajectory found for method '{}' and params", incoming_method)
                    },
                    "id": incoming_id.cloned().unwrap_or(Value::Null)
                })
            }
        };

        let payload = serde_json::to_string(&response)? + "\n";
        stdout.write_all(payload.as_bytes()).await?;
        stdout.flush().await?;
    }

    Ok(())
}

fn compare_params(a: Option<&Value>, b: Option<&Value>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(va), Some(vb)) => {
            // Simple check: do they represent equivalent JSON structures
            va == vb
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compare_params() {
        let p1 = json!({"foo": "bar"});
        let p2 = json!({"foo": "bar"});
        let p3 = json!({"foo": "baz"});
        assert!(compare_params(Some(&p1), Some(&p2)));
        assert!(!compare_params(Some(&p1), Some(&p3)));
        assert!(compare_params(None, None));
    }
}
