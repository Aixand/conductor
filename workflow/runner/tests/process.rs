use job_runner::{
    client::Client,
    model::{Job, JobState, Request, Submission},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tempfile::TempDir;

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn required_sentinel_rejects_missing_or_partial_configuration_before_open() {
    let dir = TempDir::new().unwrap();
    let home = dir.path().join("unclaimed");
    for partial in [false, true] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_runner"));
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("RUNNER_SENTINEL_") {
                command.env_remove(key);
            }
        }
        if partial {
            command.env("RUNNER_SENTINEL_TOKEN", "sensitive-fixture");
        }
        let result = command
            .arg("--home")
            .arg(&home)
            .args(["serve", "--require-sentinel"])
            .output()
            .unwrap();
        assert!(!result.status.success());
        let error = String::from_utf8(result.stderr).unwrap();
        assert!(error.contains("configuration") && !error.contains("sensitive-fixture"));
        assert!(!home.exists());
    }
}

fn spawn(home: &Path) -> Server {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runner"));
    command.arg("--home").arg(home).arg("serve");
    spawn_command(&mut command)
}

fn spawn_command(command: &mut Command) -> Server {
    Server(
        command
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

#[cfg(unix)]
fn review_graph(version: u32) -> Value {
    json!({
        "format":"aixand.workflow-graph","version":version,"context":{},
        "groups":{"review":["review"]},"dependencies":{"review":[]},
        "workflow":{"ir_version":"0.1","inputs":{},"name":"Review",
            "body":{"kind":"sequence","steps":[{"kind":"operation","id":"review",
                "operation":{"id":"aixand.project.chat","version":"1.0.0"},
                "inputs":{"title":{"kind":"literal","value":"Review"},"instruction":{"kind":"literal","value":"Review the change"},"reports":{"kind":"literal","value":{}}}
            }]},
            "outputs":{"report":{"type":{"kind":"json"},"value":{"kind":"ref","source":"step","step":"review","output":"result"}}}}
    })
}

#[cfg(unix)]
#[tokio::test]
async fn binding_retries_survive_backoff_restart_and_reconcile_lost_acceptance() {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::UnixListener,
        sync::mpsc,
    };
    let home = TempDir::new().unwrap();
    let effect_socket = home.path().join("retry.sock");
    let listener = UnixListener::bind(&effect_socket).unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let fixture = tokio::spawn(async move {
        let mut launches = std::collections::HashMap::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let request: Value = serde_json::from_str(&line).unwrap();
            let reply = match request["op"].as_str().unwrap() {
                "graph_validate" => json!({"ok":true,"data":{"valid":true}}),
                "graph_retry_support" => json!({"ok":true,"data":{"receipt_version":1}}),
                "ack_result" => json!({"ok":true,"data":{"acknowledged":true}}),
                "cancel" => json!({"ok":true,"data":{
                    "cancelled":true, "job_id":request["args"]["job_id"], "step_id":request["args"]["step_id"]
                }}),
                "graph_start_retry" => {
                    let args = &request["args"];
                    let count = launches
                        .entry(args["job_id"].as_str().unwrap().to_owned())
                        .or_insert(0);
                    *count += 1;
                    send.send((args.clone(), wall_time())).unwrap();
                    if *count == 1 || args["step"]["instruction"] == "Always busy" {
                        json!({"ok":true,"data":{"retry_rejection":args["retry_attempt"]}})
                    } else if *count == 2 {
                        continue; // Accepted by the owner. The response is lost.
                    } else {
                        json!({"ok":true,"data":{"state":"completed","chat_id":"chat-one","result":{"report":"accepted once"}}})
                    }
                }
                unexpected => panic!("Unexpected effect request {unexpected}"),
            };
            stream
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
        }
    });
    let start = || {
        spawn_command(
            Command::new(env!("CARGO_BIN_EXE_runner"))
                .arg("--home")
                .arg(home.path())
                .arg("serve")
                .arg("--effect-host")
                .arg(&effect_socket),
        )
    };
    let mut original = start();
    let client = Client::new(home.path());
    ready(&client).await;

    let mut graph = review_graph(2);
    graph["dependencies"]["after"] = json!(["review"]);
    graph["groups"]["after"] = json!(["after"]);
    graph["workflow"]["body"]["steps"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "kind":"operation","id":"after","operation":{"id":"workflow.text","version":"1.0.0"},
            "inputs":{"value":{"kind":"ref","source":"step","step":"review","output":"result"}},
        }));
    graph["retryPolicies"] = json!({"review":{"version":1,"maxAttempts":2,"delayMs":1_000}});
    let job = submit_graph(&client, "retry-resume", graph.clone()).await;
    let (first, _) = tokio::time::timeout(Duration::from_secs(5), requests.recv())
        .await
        .unwrap()
        .unwrap();
    let scheduled = wait_for_event(&client, &job, "retry_scheduled").await;
    let retained_id = scheduled["data"]["attempt"]["id"].clone();
    let ready_at = scheduled["data"]["attempt"]["ready_at"].as_i64().unwrap();
    assert_eq!(scheduled["data"]["attempt"]["ordinal"], 2);
    assert_eq!(first["retry_attempt"]["ordinal"], 1);
    let mut amendment = graph.clone();
    amendment["retryPolicies"]["review"]["maxAttempts"] = json!(3);
    let locked = client
        .request(Request::Amend {
            id: job.clone(),
            key: "change-retries".into(),
            expected_revision: 1,
            workflow: amendment,
            authoring: None,
        })
        .await
        .unwrap_err();
    assert_eq!(locked.code, "step_locked", "{locked}");
    client
        .request(Request::Hold { id: job.clone() })
        .await
        .unwrap();
    original.0.kill().unwrap();
    original.0.wait().unwrap();
    assert!(requests.try_recv().is_err());

    let _restarted = start();
    ready(&client).await;
    let remaining = ready_at.saturating_sub(wall_time()).max(0) as u64;
    assert!(
        tokio::time::timeout(Duration::from_millis(remaining + 250), requests.recv())
            .await
            .is_err()
    );
    client
        .request(Request::Release {
            id: job.clone(),
            expected_control_revision: None,
        })
        .await
        .unwrap();
    let (second, dispatched_at) = tokio::time::timeout(Duration::from_secs(5), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(dispatched_at >= ready_at);
    assert_eq!(
        second["retry_attempt"],
        json!({"id":retained_id,"ordinal":2})
    );
    let mut expected = first;
    expected["retry_attempt"] = second["retry_attempt"].clone();
    assert_eq!(second, expected);
    let uncertain = wait_for_state(&client, &job, "uncertain").await;
    assert_eq!(uncertain["error"]["code"], "effect_uncertain");
    assert!(requests.try_recv().is_err());
    client
        .request(Request::Resume {
            id: job.clone(),
            expected_control_revision: None,
        })
        .await
        .unwrap();
    let (reconciled, _) = tokio::time::timeout(Duration::from_secs(5), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reconciled, second);
    let completed = wait_for_state(&client, &job, "completed").await;
    assert_eq!(completed["result"]["report"]["report"], "accepted once");
    let saved = wait_for_event(&client, &job, "retry_scheduled").await;
    assert_eq!(saved["data"]["attempt"]["id"], retained_id);

    graph["workflow"]["body"]["steps"][0]["inputs"]["instruction"]["value"] = json!("Always busy");
    graph["retryPolicies"]["review"]["delayMs"] = json!(1);
    let exhausted = submit_graph(&client, "retry-cap", graph.clone()).await;
    let failed = wait_for_state(&client, &exhausted, "failed").await;
    assert_eq!(failed["error"]["code"], "retry_exhausted");
    assert_eq!(
        wait_for_event(&client, &exhausted, "retry_exhausted").await["data"]["attempt"]["ordinal"],
        2
    );
    assert!(requests.try_recv().is_ok());
    assert!(requests.try_recv().is_ok());
    assert!(requests.try_recv().is_err());

    graph["retryPolicies"]["review"]["delayMs"] = json!(60_000);
    let cancelled = submit_graph(&client, "retry-cancel", graph.clone()).await;
    wait_for_event(&client, &cancelled, "retry_scheduled").await;
    client
        .request(Request::Cancel {
            id: cancelled.clone(),
        })
        .await
        .unwrap();
    wait_for_state(&client, &cancelled, "cancelled").await;
    assert!(requests.try_recv().is_ok());
    assert!(requests.try_recv().is_err());

    graph["retryPolicies"]["after"] = graph["retryPolicies"]["review"].clone();
    let invalid = client
        .request(Request::Submit {
            submission: Submission {
                key: "invalid-binding".into(),
                workflow: graph,
                inputs: json!({}),
                metadata: json!({}),
            },
        })
        .await
        .unwrap_err();
    assert_eq!(invalid.code, "retry_policy");
    fixture.abort();
}

#[cfg(unix)]
fn wall_time() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[cfg(unix)]
async fn submit_graph(client: &Client, key: &str, workflow: Value) -> String {
    client
        .request(Request::Submit {
            submission: Submission {
                key: key.into(),
                workflow,
                inputs: json!({}),
                metadata: json!({}),
            },
        })
        .await
        .unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[cfg(unix)]
async fn wait_for_event(client: &Client, job: &str, kind: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = client
                .request(Request::Events {
                    id: job.into(),
                    after: 0,
                    limit: 100,
                })
                .await
                .unwrap();
            if let Some(event) = page["events"]
                .as_array()
                .unwrap()
                .iter()
                .find(|event| event["kind"] == kind)
            {
                break event.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[cfg(unix)]
async fn wait_for_state(client: &Client, job: &str, state: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let result = client
                .request(Request::Result { id: job.into() })
                .await
                .unwrap();
            if result["state"] == state {
                break result;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn graph_acknowledges_only_durable_reports_and_reuses_them_after_a_crash() {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::UnixListener,
        sync::mpsc,
    };

    for version in [1, 2] {
        let home = TempDir::new().unwrap();
        let effect_socket = home.path().join("effects.sock");
        let listener = UnixListener::bind(&effect_socket).unwrap();
        let (send, mut requests) = mpsc::unbounded_channel();
        let fixture = tokio::spawn(async move {
            let mut lose_ack = true;
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                let request: Value = serde_json::from_str(&line).unwrap();
                let op = request["op"].as_str().unwrap();
                send.send(request.clone()).unwrap();
                let data = match op {
                    "graph_validate" => json!({"valid":true}),
                    "graph_start" | "graph_start_v2" => json!({
                        "state":"completed","chat_id":"chat-1","result":{"report":"verified"}
                    }),
                    "ack_result" if lose_ack => {
                        lose_ack = false;
                        continue;
                    }
                    "ack_result" => json!({"acknowledged":true}),
                    unexpected => panic!("Unexpected effect request {unexpected}"),
                };
                let response = format!("{}\n", json!({"ok":true,"data":data}));
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let start = || {
            spawn_command(
                Command::new(env!("CARGO_BIN_EXE_runner"))
                    .arg("--home")
                    .arg(home.path())
                    .arg("serve")
                    .arg("--effect-host")
                    .arg(&effect_socket),
            )
        };
        let mut original = start();
        let client = Client::new(home.path());
        ready(&client).await;
        let graph = review_graph(version);
        let accepted = client
            .request(Request::Submit {
                submission: Submission {
                    key: format!("graph-{version}"),
                    workflow: graph,
                    inputs: json!({}),
                    metadata: json!({}),
                },
            })
            .await
            .unwrap();
        let job = accepted["job"]["id"].as_str().unwrap();
        let mut observed = Vec::new();
        let first_ack = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let request = requests.recv().await.unwrap();
                if request["op"] == "ack_result" {
                    break request;
                }
                observed.push(request);
            }
        })
        .await
        .unwrap();
        assert_eq!(observed.len(), 2, "{observed:?}");
        assert_eq!(first_ack["args"], json!({"job_id":job,"step_id":"review"}));
        let state = Connection::open_with_flags(
            home.path().join("jobs.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let checkpoint: String = state
            .query_row(
                "SELECT data FROM checkpoints WHERE job_id=?",
                [job],
                |row| row.get(0),
            )
            .unwrap();
        let checkpoint: Value = serde_json::from_str(&checkpoint).unwrap();
        assert_eq!(
            checkpoint["graph_reports"]["review"]["result"],
            json!({"report":"verified"})
        );
        drop(state);
        original.0.kill().unwrap();
        original.0.wait().unwrap();
        let _restarted = start();
        ready(&client).await;
        let replay = tokio::time::timeout(Duration::from_secs(10), requests.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replay, first_ack);
        let result = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let value = client
                    .request(Request::Result { id: job.into() })
                    .await
                    .unwrap();
                if value["state"] == "completed" {
                    break value;
                }
                assert_eq!(value["state"], "running");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(result["result"], json!({"report":{"report":"verified"}}));
        assert!(requests.try_recv().is_err());
        fixture.abort();
    }
}

async fn ready(client: &Client) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while client.request(Request::Health).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn real_process_crash_retains_uncertainty_and_never_replays_the_attempt() {
    let dir = TempDir::new().unwrap();
    let mut server = spawn(dir.path());
    let client = Client::new(dir.path());
    ready(&client).await;
    let mut workflow: Value =
        serde_json::from_str(include_str!("../examples/verify.json")).unwrap();
    let step = workflow["body"]["steps"][0].clone();
    let steps = workflow["body"]["steps"].as_array_mut().unwrap();
    // Real, pure IR operations generate enough durable events to interrupt in flight.
    for i in 0..2000 {
        let mut step = step.clone();
        step["id"] = json!(format!("verify_{i}"));
        steps.push(step);
    }
    let submission = Submission {
        key: "crash".into(),
        workflow,
        inputs: json!({"title":"test","body":"workflow"}),
        metadata: json!({}),
    };
    let submit_client = client.clone();
    let pending_submission = submission.clone();
    let pending = tokio::spawn(async move {
        submit_client
            .request(Request::Submit {
                submission: pending_submission,
            })
            .await
    });
    // Observe the committed attempt independently of Runner's socket handlers.
    // Pure IR work can finish before an inspect response gets CPU or the store lock.
    let database = Connection::open_with_flags(
        dir.path().join("jobs.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let original = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let payload: Option<String> = database
                .query_row(
                    "SELECT payload FROM jobs WHERE submission_key='crash'",
                    [],
                    |row| row.get(0),
                )
                .optional()
                .unwrap();
            if let Some(payload) = payload {
                let job: Job = serde_json::from_str(&payload).unwrap();
                if job.state == JobState::Running {
                    break job;
                }
                assert_eq!(job.state, JobState::Queued);
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    server.0.kill().unwrap();
    server.0.wait().unwrap();
    let id = original.id.clone();
    if let Ok(accepted) = pending.await.unwrap() {
        assert_eq!(accepted["job"]["id"], id);
    }
    let _restarted = spawn(dir.path());
    ready(&client).await;
    let recovered = client
        .request(Request::Inspect { id: id.clone() })
        .await
        .unwrap();
    assert_eq!(recovered["state"], "uncertain");
    assert_eq!(recovered["error"]["code"], "service_interrupted");
    assert_eq!(recovered["attempt_id"], original.attempt_id.unwrap());
    let replay = client
        .request(Request::Submit { submission })
        .await
        .unwrap();
    assert_eq!(replay["job"]["id"], id);
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["job"]["state"], "uncertain");
}

#[tokio::test]
async fn python_client_and_cli_use_the_live_socket_protocol() {
    let dir = TempDir::new().unwrap();
    let _server = spawn(dir.path());
    let client = Client::new(dir.path());
    ready(&client).await;
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let python =
        Command::new(std::env::var_os("RUNNER_TEST_PYTHON").unwrap_or_else(|| "python3".into()))
            .env("PYTHONPATH", root.join("python"))
            .arg(root.join("examples/submit.py"))
            .arg("--home")
            .arg(dir.path())
            .output()
            .unwrap();
    assert!(
        python.status.success(),
        "{}",
        String::from_utf8_lossy(&python.stderr)
    );
    assert!(String::from_utf8_lossy(&python.stdout).contains("\"passed\": true"));
    let output = Command::new(env!("CARGO_BIN_EXE_runner"))
        .arg("--home")
        .arg(dir.path())
        .arg("submit")
        .arg(root.join("examples/verify.json"))
        .arg("--inputs")
        .arg(root.join("examples/inputs.json"))
        .arg("--key")
        .arg("python-verifier-example")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let replay: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(replay["replayed"], true);
    let id = replay["job"]["id"].as_str().unwrap();
    let events = Command::new(env!("CARGO_BIN_EXE_runner"))
        .arg("--home")
        .arg(dir.path())
        .arg("events")
        .arg(id)
        .arg("--follow")
        .output()
        .unwrap();
    assert!(events.status.success());
    let lines: Vec<Value> = String::from_utf8(events.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.last().unwrap()["data"]["state"], "completed");
}
