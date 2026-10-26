use protrus_runtime_wasm::component_host::{
    HttpLimits, HttpRequest, invoke_component, invoke_component_after_epoch_deadline,
    invoke_component_http, invoke_component_with_fuel, load_component,
};
use std::{env, fs};

fn main() {
    let path = env::args()
        .nth(1)
        .expect("usage: module_component_smoke <component.wasm>");
    let bytes = fs::read(path).expect("read component");
    load_component(&bytes).expect("instantiate module component with host imports");
    assert_eq!(
        invoke_component(&bytes, "GET".into(), "/hello".into()).unwrap(),
        (200, b"GET /hello".to_vec())
    );
    let response = invoke_component_http(
        &bytes,
        HttpRequest {
            method: "POST".into(),
            path: "/http".into(),
            headers: vec![("x-request-id".into(), "smoke".into())],
            body: b"request body".to_vec(),
        },
        HttpLimits::default(),
        100_000,
    )
    .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(
        response.headers,
        vec![("content-type".into(), "text/plain".into())]
    );
    assert_eq!(response.body, b"POST /http".to_vec());
    assert!(invoke_component_with_fuel(&bytes, "GET".into(), "/hello".into(), 0).is_err());
    assert!(invoke_component_after_epoch_deadline(&bytes).is_err());
    assert_eq!(
        invoke_component(&bytes, "GET".into(), "/after-fuel".into()).unwrap(),
        (200, b"GET /after-fuel".to_vec())
    );
}
