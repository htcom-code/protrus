use std::{env, fs};
use wasmtime::component::Component;
use wasmtime::{Config, Engine};

fn main() {
    let path = env::args()
        .nth(1)
        .expect("usage: component_smoke <component.wasm>");
    let mut config = Config::new();
    config.wasm_component_model(true);
    let engine = Engine::new(&config).expect("create component engine");
    let bytes = fs::read(path).expect("read component");
    Component::new(&engine, bytes).expect("load valid component");
}
