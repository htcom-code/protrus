wit_bindgen::generate!({
    path: "wit",
    world: "module",
});

struct Module;

impl Guest for Module {
    fn handle(request: Request) -> Result<Response, ModuleError> {
        if request.path.starts_with("/control") {
            return Err(ModuleError::Forbidden("reserved route".into()));
        }
        if request.path == "/db" {
            let transaction = protrus::module::db::begin("test")
                .map_err(|error| ModuleError::Internal(error.code))?;
            let body = transaction
                .query("SELECT payload FROM records", b"[]")
                .map_err(|error| ModuleError::Internal(error.code))?;
            transaction
                .rollback()
                .map_err(|error| ModuleError::Internal(error.code))?;
            return Ok(Response {
                status: 200,
                headers: vec![("content-type".into(), "application/octet-stream".into())],
                body,
            });
        }
        if request.path == "/db-unknown" {
            let _transaction = protrus::module::db::begin("missing")
                .map_err(|error| ModuleError::Internal(error.code))?;
            return Ok(Response {
                status: 200,
                headers: vec![],
                body: b"unexpected scope access".to_vec(),
            });
        }
        if request.path == "/db-bridge" {
            let _transaction = protrus::module::db::begin("test")
                .map_err(|error| ModuleError::Internal(error.code))?;
            let body = protrus::module::bridge::call("wait", "1", b"pending")
                .map_err(|error| ModuleError::Internal(error.code))?;
            return Ok(Response {
                status: 200,
                headers: vec![("content-type".into(), "application/octet-stream".into())],
                body,
            });
        }
        if request.path == "/db-drop" {
            let transaction = protrus::module::db::begin("test")
                .map_err(|error| ModuleError::Internal(error.code))?;
            transaction
                .query("DELETE FROM records WHERE id = 1 RETURNING payload", b"[]")
                .map_err(|error| ModuleError::Internal(error.code))?;
            return Ok(Response {
                status: 200,
                headers: vec![],
                body: b"resource dropped".to_vec(),
            });
        }
        if request.path == "/trap" {
            core::arch::wasm32::unreachable()
        }
        if request.path == "/db-trap" {
            let transaction = protrus::module::db::begin("test")
                .map_err(|error| ModuleError::Internal(error.code))?;
            transaction
                .query("DELETE FROM records WHERE id = 1 RETURNING payload", b"[]")
                .map_err(|error| ModuleError::Internal(error.code))?;
            core::arch::wasm32::unreachable()
        }
        if request.path == "/db-fail" {
            let transaction = protrus::module::db::begin("test")
                .map_err(|error| ModuleError::Internal(error.code))?;
            transaction
                .query("SELECT missing_column FROM records", b"[]")
                .map_err(|error| ModuleError::Internal(error.code))?;
        }
        if request.path == "/db-deadline" {
            let transaction = protrus::module::db::begin("test")
                .map_err(|error| ModuleError::Internal(error.code))?;
            transaction
                .query("DELETE FROM records WHERE id = 1 RETURNING payload", b"[]")
                .map_err(|error| ModuleError::Internal(error.code))?;
            loop {
                core::hint::spin_loop();
            }
        }
        if request.path == "/bridge" {
            let body = protrus::module::bridge::call("echo", "1", b"guest-bridge")
                .map_err(|error| ModuleError::Internal(error.code))?;
            return Ok(Response {
                status: 200,
                headers: vec![("content-type".into(), "application/octet-stream".into())],
                body,
            });
        }
        Ok(Response {
            status: 200,
            headers: vec![("content-type".into(), "text/plain".into())],
            body: format!("{} {}", request.method, request.path).into_bytes(),
        })
    }
}

export!(Module);
