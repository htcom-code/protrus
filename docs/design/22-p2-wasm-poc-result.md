# 22 — P2 Wasmtime lifecycle PoC 결과

## 통과한 검증

`protrus-runtime-wasm`은 private PoC crate이며, guest SDK나 안정 public ABI를 제공하지 않는다.
Wasmtime 38의 core-WASM module로 다음을 실행 가능 테스트로 검증했다.

1. A generation을 lease한 요청은 B activation 뒤에도 A의 응답을 완료하고, 새 lease는 B를 본다.
2. ABI mismatch candidate는 verify에서 실패하며 현재 active generation을 교체하지 않는다.
3. generation-local instance pool은 정상 invocation만 반납한다. fuel exhaustion/trap instance는 폐기되어
   이후 invocation을 오염시키지 않는다.
4. `protrus:capability` import는 manifest가 선언하지 않은 경우 prepare 이전에 거부한다.
5. Store별 memory/table 상한을 설정하며, guest memory growth가 memory policy를 넘으면 거부된다.
6. Rust `wit-bindgen` guest를 `cargo component build`로 component로 패키징하고, Wasmtime component
   engine이 생성물을 정상적으로 load한다.
7. 설계된 `protrus:module@0.1.0` world의 guest가 `handle(request)`를 구현한 component로 빌드된다.
8. Wasmtime host가 `config`·`observe` import를 제공하고 typed `handle(request)` invocation의 response를 받는다.
9. component invocation은 host fuel budget을 사용하며, fuel 소진 요청 뒤의 새 Store 요청은 정상 실행된다.
10. host가 Store epoch deadline을 arm하고 engine epoch을 전진하면 component invocation이 취소된다.
11. core-WASM invocation은 wall-clock deadline에서 epoch을 전진하고 `deadline` trace reason(HTTP 504)을
    보존한다.
12. component HTTP 호출은 request-owned cancellation group을 `control.cancelled` 및 config/observe
    hostcall에 공유하며, deadline 만료 시 이 group을 취소한다.
13. module generation별 idle pool(기본 16), in-flight admission(기본 64), drain deadline(기본 30초)을
    적용한다. drain 중 새 호출은 차단되고, timeout된 drain은 retry 가능한 상태와 runtime snapshot으로 남는다.
14. `wasi*` import는 prepare 단계에서 명시적으로 거부하며, component HTTP는 request/response body
    상한과 response hop-by-hop/header-injection filtering을 적용한다.

### Component smoke 재현

P2 guest는 WASI 없는 `wasm32-unknown-unknown` component로 검증한다.

```bash
cargo component build --release --manifest-path poc/module-component/Cargo.toml
cargo run -p protrus-runtime-wasm --example module_component_smoke -- \
  poc/module-component/target/wasm32-unknown-unknown/release/protrus_module_component.wasm
```

`wasm32-wasip1` 산출물은 `wasi:cli/environment` import를 가지므로 현재 deny 정책에서 linker가 거부한다.
이는 허용 대상이 아니라 P2 policy 검증의 일부다.

### Non-Rust core-WASM golden

TinyGo `wasm-unknown` target은 WASI import 없이 P2 core lifecycle ABI를 생성한다. 다음 fixture는
`abi_version() = 1`, `version() = 7`을 Wasmtime prepare/verify/activate/invoke 경계에서 검증한다.

```bash
tinygo build -target=wasm-unknown -buildmode=c-shared -scheduler=none -gc=leaking -no-debug \
  -o target/tinygo-core.wasm poc/core-wasm-tinygo/main.go
cargo run -p protrus-runtime-wasm --example tinygo_core_smoke -- target/tinygo-core.wasm
```

### Non-Rust WIT component golden

TinyGo는 `wasm-tools component embed`를 통해 custom WIT world를 component metadata로 붙인다. fixture는
canonical ABI의 `handle`, `cabi_realloc`을 구현하고 Rust host smoke의 GET·POST request/response 검증을
통과한다.

```bash
tinygo build -target=wasm-unknown -buildmode=c-shared -scheduler=none -gc=leaking -no-debug \
  -wit-package poc/module-component/wit -wit-world module \
  -o target/tinygo-wit.wasm poc/module-component-tinygo/main.go
cargo run -p protrus-runtime-wasm --example module_component_smoke -- target/tinygo-wit.wasm
```

`wasm-tools`는 TinyGo의 WIT embedding 단계에 필요하다. fixture는 host binding 생성기가 아닌 canonical ABI
lowering을 직접 검증하는 golden이며, production guest SDK로 제공하지 않는다.

## 현재 ABI

PoC guest는 import 없이 `abi_version() -> s32`, `version() -> s32`를 export한다. 이것은 hot-swap,
fuel 및 pool 소유권을 검증하기 위한 최소 ABI일 뿐, 최종 Protrus module ABI가 아니다.

## P2의 의도적 경계와 남은 gate

- P2 HTTP body는 WIT `list<u8>`의 소유값이다. Protean `ReverseProxy`의 servlet/worker streaming과는
  non-parity이고, `protrus:stream` resource의 credit, drop, deadline, integration fixture는 P7 gate다.
- Protean의 현재 stream 근거는 `src/test/java/org/htcom/protean/WorkerRpcBridgeStreamTest.java`다. worker가
  `StreamPort.download(500000)`의 `InputStream`을 소비하고 main이 `application/octet-stream` chunked 응답을
  생성하는 bridge fixture를 검증하지만, guest WIT resource의 credit/read/drop ABI는 정의하지 않는다. 따라서
  Protrus는 이 테스트만으로 `protrus:stream` surface를 공개하지 않으며, 해당 ABI는 별도 source evidence와
  migration note가 생길 때까지 non-parity로 유지한다.
- `invoke_component_http_traced` adapter는 deadline/fuel/trap/cancellation 원인을 `TraceStore`에 즉시
  기록한다. 이를 실제 production module-serving router에 조립하는 일은 아직 없다.
- config/observe 외의 미래 capability는 cancellation group, timeout, audit, quota, manifest policy,
  route-independent integration test를 모두 갖추기 전에는 linker에 추가하지 않는다.
- `wasi*` core import 거부와 signed manifest capability allow-list, duplicate/count quota, gate-rejection
  audit은 구현됐다. `register_verified_signed_artifact`는 signed `component.wasm`와 manifest capability
  set을 함께 runtime에 등록한다. P2 config read, observe event, observe attribute는 invocation-local
  quota를 적용한다. DB/bridge/stream 등 이후 capability별 runtime resource quota는 해당 capability와 함께
  남아 있다.
- 현재 runtime snapshot은 active/prepared/draining generation, idle instance, in-flight invocation의
  in-process gauge다. 외부 metrics exporter와 shutdown load test는 이후 operations gate에서 검증한다.

따라서 이 결과는 Wasmtime backend를 계속 진행할 근거는 제공하지만, component public API를 안정화하거나
P4 worker/container API를 확정할 근거는 아직 제공하지 않는다.
