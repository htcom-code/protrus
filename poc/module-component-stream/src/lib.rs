wit_bindgen::generate!({
    path: "../module-component/wit-v02",
    world: "http-stream-module",
});

struct Module;

impl Guest for Module {
    fn handle(request: Request) -> Result<Response, ModuleError> {
        let reader =
            match protrus::module::bridge::call_stream("fixture-stream", "1", b"stream-input") {
                Ok(reader) => reader,
                Err(error) => return Ok(failure(&error.code, &error.message)),
            };
        let mut body = Vec::new();
        let mut sequence = 0;
        loop {
            let chunk = match reader.read(7) {
                Ok(chunk) => chunk,
                Err(error) => return Ok(failure(&error.code, &error.message)),
            };
            if chunk.sequence != sequence {
                return Err(ModuleError::Internal("stream sequence mismatch".into()));
            }
            if chunk.eof {
                break;
            }
            body.extend_from_slice(&chunk.bytes);
            sequence += 1;
        }
        if let Err(error) = reader.close() {
            return Ok(failure(&error.code, &error.message));
        }
        Ok(Response {
            status: 200,
            headers: vec![("content-type".into(), "application/octet-stream".into())],
            body: [request.path.as_bytes(), b":", &body].concat(),
        })
    }
}

fn failure(code: &str, message: &str) -> Response {
    Response {
        status: 502,
        headers: vec![],
        body: format!("{code}: {message}").into_bytes(),
    }
}

export!(Module);
