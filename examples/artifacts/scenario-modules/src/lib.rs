//! Wasm counterparts of the `java_mcp` example modules the MCP scenarios deploy.
//!
//! The component request carries no query string (design 25 §2), so inputs that
//! Java reads from `?n=` / `?msg=` arrive as the request body here.

wit_bindgen::generate!({
    path: "../../../poc/module-component/wit",
    world: "module",
});

struct Module;

fn ok(body: String) -> Response {
    Response {
        status: 200,
        headers: vec![("content-type".into(), "text/plain".into())],
        body: body.into_bytes(),
    }
}

fn not_found() -> Response {
    Response {
        status: 404,
        headers: vec![],
        body: Vec::new(),
    }
}

impl Guest for Module {
    fn handle(request: Request) -> Result<Response, ModuleError> {
        let input = String::from_utf8(request.body)
            .map_err(|_| ModuleError::BadRequest("body is not UTF-8".into()))?;
        #[cfg(any(feature = "wk-calc", feature = "wk-calc-v2"))]
        if request.path == "/wk/square" {
            let n: i64 = input
                .trim()
                .parse()
                .map_err(|_| ModuleError::BadRequest("n is not an integer".into()))?;
            let suffix = if cfg!(feature = "wk-calc-v2") { " v2" } else { "" };
            return Ok(ok(format!("square={}{suffix}", n * n)));
        }
        #[cfg(feature = "ip-echo")]
        if request.path == "/ip/echo" {
            return Ok(ok(format!("echo={}", input.trim())));
        }
        let _ = input;
        Ok(not_found())
    }
}

export!(Module);
