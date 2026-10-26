use protrus_core::ModuleRecord;
use protrus_runtime_wasm::{
    async_component_host::AsyncStreamBridgeRegistry,
    component_host::CancellationToken,
    stream::{DEFAULT_STREAM_TOTAL_BYTES, MAX_STREAM_CHUNK_BYTES, PullStreamReader},
};
use protrus_runtime_worker::{
    WorkerStreamCloseFrame, WorkerStreamCloseReply, WorkerStreamOpenFrame, WorkerStreamOpenReply,
    WorkerStreamReadFrame, WorkerStreamReadReply, WorkerStreamSessionAccept,
    WorkerStreamSessionHello, transport,
};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

const MAX_STREAM_OPEN_INPUT_BYTES: usize = 64 * 1024;
const MAX_PARALLEL_STREAMS: usize = 16;
const STREAM_DEADLINE: Duration = Duration::from_secs(30);

pub fn start_worker_stream_server(
    path: PathBuf,
    record: ModuleRecord,
    bridges: AsyncStreamBridgeRegistry,
) -> Result<(), String> {
    if !path.is_absolute() {
        return Err("worker stream socket path must be absolute".into());
    }
    let parent = path
        .parent()
        .ok_or_else(|| "worker stream socket has no parent directory".to_owned())?;
    fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    if path.exists() {
        fs::remove_file(&path).map_err(|error| error.to_string())?;
    }
    let listener = UnixListener::bind(&path).map_err(|error| error.to_string())?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .map_err(|error| error.to_string())?;
    listener
        .set_nonblocking(true)
        .map_err(|error| error.to_string())?;
    let artifact_digest = record.artifact_digest.clone();
    thread::Builder::new()
        .name(format!(
            "worker-stream-{}-{}",
            record.module_id, record.revision.0
        ))
        .spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        if stream.set_nonblocking(false).is_err() {
                            continue;
                        }
                        let _ =
                            stream.set_read_timeout(Some(STREAM_DEADLINE + Duration::from_secs(2)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                        {
                            let _ = serve_worker_stream_session(
                                &mut stream,
                                &record,
                                &artifact_digest,
                                &bridges,
                                &runtime,
                            );
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if Instant::now() >= deadline {
                            break;
                        }
                        thread::sleep(Duration::from_millis(20));
                    }
                    Err(_) => break,
                }
            }
            let _ = fs::remove_file(&path);
        })
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn serve_worker_stream_session(
    stream: &mut std::os::unix::net::UnixStream,
    record: &ModuleRecord,
    artifact_digest: &str,
    bridges: &AsyncStreamBridgeRegistry,
    runtime: &tokio::runtime::Runtime,
) -> Result<(), String> {
    let hello: WorkerStreamSessionHello =
        transport::read_frame(stream).map_err(|error| error.to_string())?;
    let valid = hello.module_id == record.module_id
        && hello.revision == record.revision
        && hello.artifact_digest == artifact_digest;
    transport::write_frame(
        stream,
        &WorkerStreamSessionAccept {
            accepted: valid,
            error_message: (!valid).then(|| "worker stream identity mismatch".into()),
        },
    )
    .map_err(|error| error.to_string())?;
    if !valid {
        return Err("worker stream identity mismatch".into());
    }

    let mut readers = BTreeMap::<String, PullStreamReader>::new();
    loop {
        let value: serde_json::Value =
            transport::read_frame(stream).map_err(|error| error.to_string())?;
        if value.get("service").is_some() {
            serve_open(
                stream,
                value,
                record,
                artifact_digest,
                bridges,
                runtime,
                &mut readers,
            )?;
        } else if value.get("credit").is_some() {
            serve_read(stream, value, &mut readers)?;
        } else {
            serve_close(stream, value, &mut readers)?;
        }
    }
}

fn serve_open(
    stream: &mut std::os::unix::net::UnixStream,
    value: serde_json::Value,
    record: &ModuleRecord,
    artifact_digest: &str,
    bridges: &AsyncStreamBridgeRegistry,
    runtime: &tokio::runtime::Runtime,
    readers: &mut BTreeMap<String, PullStreamReader>,
) -> Result<(), String> {
    let open: WorkerStreamOpenFrame = match serde_json::from_value(value) {
        Ok(open) => open,
        Err(error) => return Err(error.to_string()),
    };
    let fail = |code: &str, message: String| WorkerStreamOpenReply {
        stream_id: open.stream_id.clone(),
        accepted: false,
        error_code: Some(code.into()),
        error_message: Some(message),
    };
    let error = if open.module_id != record.module_id
        || open.revision != record.revision
        || open.artifact_digest != artifact_digest
    {
        Some((
            "identity",
            "stream request does not match worker deployment".to_owned(),
        ))
    } else if open.stream_id.is_empty()
        || open.stream_id.len() > 128
        || open.service.is_empty()
        || open.version.is_empty()
        || open.input.len() > MAX_STREAM_OPEN_INPUT_BYTES
    {
        Some((
            "invalid_request",
            "stream open request exceeds host policy".to_owned(),
        ))
    } else if readers.len() >= MAX_PARALLEL_STREAMS || readers.contains_key(&open.stream_id) {
        Some(("quota_exceeded", "worker stream quota exceeded".to_owned()))
    } else {
        None
    };
    if let Some((code, message)) = error {
        transport::write_frame(stream, &fail(code, message)).map_err(|error| error.to_string())?;
        return Ok(());
    }
    let producer =
        runtime.block_on(bridges.open_registered(&open.service, &open.version, &open.input));
    let producer = match producer {
        Ok(producer) => producer,
        Err(error) => {
            transport::write_frame(stream, &fail(&error.code, error.message))
                .map_err(|error| error.to_string())?;
            return Ok(());
        }
    };
    let reader = match PullStreamReader::new(
        producer,
        CancellationToken::default(),
        Instant::now() + STREAM_DEADLINE,
        MAX_STREAM_CHUNK_BYTES,
        DEFAULT_STREAM_TOTAL_BYTES,
    ) {
        Ok(reader) => reader,
        Err(error) => {
            transport::write_frame(stream, &fail(error.code, error.message))
                .map_err(|error| error.to_string())?;
            return Ok(());
        }
    };
    readers.insert(open.stream_id.clone(), reader);
    transport::write_frame(
        stream,
        &WorkerStreamOpenReply {
            stream_id: open.stream_id,
            accepted: true,
            error_code: None,
            error_message: None,
        },
    )
    .map_err(|error| error.to_string())
}

fn serve_read(
    stream: &mut std::os::unix::net::UnixStream,
    value: serde_json::Value,
    readers: &mut BTreeMap<String, PullStreamReader>,
) -> Result<(), String> {
    let request: WorkerStreamReadFrame =
        serde_json::from_value(value).map_err(|error| error.to_string())?;
    request.validate().map_err(|error| error.to_string())?;
    let reply = match readers.get_mut(&request.stream_id) {
        Some(reader) => match reader.read(request.credit as usize) {
            Ok(chunk) => WorkerStreamReadReply {
                stream_id: request.stream_id,
                sequence: chunk.sequence,
                bytes: chunk.bytes,
                eof: chunk.eof,
                error_code: None,
                error_message: None,
            },
            Err(error) => WorkerStreamReadReply {
                stream_id: request.stream_id,
                sequence: 0,
                bytes: Vec::new(),
                eof: false,
                error_code: Some(error.code.into()),
                error_message: Some(error.message),
            },
        },
        None => WorkerStreamReadReply {
            stream_id: request.stream_id,
            sequence: 0,
            bytes: Vec::new(),
            eof: false,
            error_code: Some("closed".into()),
            error_message: Some("unknown worker stream".into()),
        },
    };
    transport::write_frame(stream, &reply).map_err(|error| error.to_string())
}

fn serve_close(
    stream: &mut std::os::unix::net::UnixStream,
    value: serde_json::Value,
    readers: &mut BTreeMap<String, PullStreamReader>,
) -> Result<(), String> {
    let close: WorkerStreamCloseFrame =
        serde_json::from_value(value).map_err(|error| error.to_string())?;
    let closed = if let Some(mut reader) = readers.remove(&close.stream_id) {
        reader.close().is_ok()
    } else {
        true
    };
    transport::write_frame(
        stream,
        &WorkerStreamCloseReply {
            stream_id: close.stream_id,
            closed,
        },
    )
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use protrus_core::{DesiredState, ModuleId, ObservedState, Revision};
    use protrus_runtime_wasm::{
        async_component_host::{AsyncStreamBridgeService, StreamProducerFuture},
        stream::{StreamFailure, StreamProducer},
    };
    use std::{
        os::unix::net::UnixStream,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    struct Producer(Arc<AtomicUsize>);
    impl StreamProducer for Producer {
        fn read(&mut self, _: usize) -> Result<Option<Vec<u8>>, StreamFailure> {
            Ok(Some(vec![1]))
        }
        fn close(&mut self) -> Result<(), StreamFailure> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct Service(Arc<AtomicUsize>);
    impl AsyncStreamBridgeService for Service {
        fn open(&self, _: &str, _: &str, _: &[u8]) -> StreamProducerFuture<'_> {
            let closed = self.0.clone();
            Box::pin(async move { Ok(Box::new(Producer(closed)) as Box<dyn StreamProducer>) })
        }
    }

    #[test]
    fn stream_server_rejects_wrong_identity_unknown_service_and_closes_on_disconnect() {
        let module_id = ModuleId::parse("stream-test").unwrap();
        let record = ModuleRecord {
            module_id: module_id.clone(),
            revision: Revision(1),
            scope: None,
            artifact_digest: "sha256:fixture".into(),
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Active,
        };
        let directory = PathBuf::from(format!("/tmp/ps-test-{}", std::process::id()));
        fs::create_dir_all(&directory).unwrap();
        let socket = directory.join("stream.sock");
        let bridges = AsyncStreamBridgeRegistry::default();
        let closed = Arc::new(AtomicUsize::new(0));
        bridges
            .register("known", "1", Arc::new(Service(closed.clone())))
            .unwrap();
        start_worker_stream_server(socket.clone(), record.clone(), bridges).unwrap();

        let mut wrong = UnixStream::connect(&socket).unwrap();
        transport::write_frame(
            &mut wrong,
            &WorkerStreamSessionHello {
                module_id: module_id.clone(),
                revision: Revision(1),
                artifact_digest: "sha256:wrong".into(),
            },
        )
        .unwrap();
        let rejected: WorkerStreamSessionAccept = transport::read_frame(&mut wrong).unwrap();
        assert!(!rejected.accepted);
        drop(wrong);

        let mut valid = UnixStream::connect(&socket).unwrap();
        transport::write_frame(
            &mut valid,
            &WorkerStreamSessionHello {
                module_id: module_id.clone(),
                revision: Revision(1),
                artifact_digest: record.artifact_digest.clone(),
            },
        )
        .unwrap();
        let accepted: WorkerStreamSessionAccept = transport::read_frame(&mut valid).unwrap();
        assert!(accepted.accepted);
        let open = |service: &str| WorkerStreamOpenFrame {
            stream_id: service.into(),
            module_id: module_id.clone(),
            revision: Revision(1),
            artifact_digest: record.artifact_digest.clone(),
            service: service.into(),
            version: "1".into(),
            input: vec![],
        };
        transport::write_frame(&mut valid, &open("missing")).unwrap();
        let missing: WorkerStreamOpenReply = transport::read_frame(&mut valid).unwrap();
        assert!(!missing.accepted);
        assert_eq!(missing.error_code.as_deref(), Some("not_found"));
        transport::write_frame(&mut valid, &open("known")).unwrap();
        let opened: WorkerStreamOpenReply = transport::read_frame(&mut valid).unwrap();
        assert!(opened.accepted);
        drop(valid);
        for _ in 0..40 {
            if closed.load(Ordering::SeqCst) == 1 {
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        let _ = fs::remove_dir_all(directory);
    }
}
