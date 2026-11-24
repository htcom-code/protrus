//! Wasm counterparts of the `java_mcp` example modules and shared libs the MCP scenarios deploy.
//!
//! The component request carries no query string (design 25 §2), so inputs that
//! Java reads from `?n=` / `?msg=` arrive as the request body here.

#[cfg(any(feature = "wk-calc", feature = "wk-calc-v2", feature = "ip-echo"))]
wit_bindgen::generate!({
    path: "../../../poc/module-component/wit",
    world: "module",
});

// java_mcp `wk-gatefail`: a module whose bundled tests include a deliberately false assertion.
#[cfg(feature = "wk-gatefail")]
wit_bindgen::generate!({
    path: "../../../poc/module-component/wit",
    world: "tested-module",
});

#[cfg(feature = "price-only")]
wit_bindgen::generate!({
    path: "wit",
    world: "consumer",
    generate_all,
});

#[cfg(any(feature = "acme-pricing", feature = "acme-pricing-v2"))]
wit_bindgen::generate!({
    path: "wit",
    world: "lib",
});

#[cfg(feature = "acme-pricing-incompatible")]
wit_bindgen::generate!({
    path: "wit-incompatible",
    world: "lib",
});

#[cfg(not(any(
    feature = "acme-pricing",
    feature = "acme-pricing-v2",
    feature = "acme-pricing-incompatible"
)))]
mod module {
    use super::*;

    pub struct Module;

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

    fn integer(text: Option<&str>, name: &str) -> Result<u32, ModuleError> {
        text.and_then(|text| text.parse().ok())
            .ok_or_else(|| ModuleError::BadRequest(format!("{name} is not an integer")))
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
            #[cfg(feature = "wk-gatefail")]
            if request.path == "/gf/ping" {
                return Ok(ok("pong".into()));
            }
            #[cfg(feature = "ip-echo")]
            if request.path == "/ip/echo" {
                return Ok(ok(format!("echo={}", input.trim())));
            }
            // Java: GET /price/apply?price=&pct= on PriceController; here "<price> <pct>".
            #[cfg(feature = "price-only")]
            if request.path == "/price/apply" {
                let mut words = input.split_whitespace();
                let price = integer(words.next(), "price")?;
                let pct = integer(words.next(), "pct")?;
                let applied = acme::pricing::discount::apply(price, pct);
                return Ok(ok(format!("p={applied}")));
            }
            let _ = (input, integer);
            Ok(not_found())
        }
    }

    // java_mcp `GateFailControllerTest`: one passing test and one deliberately false assertion,
    // which prints a marker first so `mcp.capture-test-output` has something to show.
    #[cfg(feature = "wk-gatefail")]
    impl exports::protrus::module::tests::Guest for Module {
        fn run(name: String) -> Result<(), String> {
            match name.as_str() {
                "ping_answers_pong" => {
                    let response = <Module as Guest>::handle(Request {
                        method: "GET".into(),
                        path: "/gf/ping".into(),
                        headers: vec![],
                        body: vec![],
                    })
                    .map_err(|error| format!("{error:?}"))?;
                    if response.body == b"pong" {
                        Ok(())
                    } else {
                        Err("expected pong".into())
                    }
                }
                "deliberately_false" => {
                    protrus::module::observe::log(
                        protrus::module::observe::Level::Info,
                        "CAPTURE_MARKER_XYZ",
                    );
                    Err("expected: <1> but was: <2>".into())
                }
                other => Err(format!("no test named {other}")),
            }
        }
    }

    #[cfg(not(feature = "wk-gatefail"))]
    export!(Module);
    #[cfg(feature = "wk-gatefail")]
    export!(Module with_types_in crate);
}

#[cfg(any(
    feature = "acme-pricing",
    feature = "acme-pricing-v2",
    feature = "acme-pricing-incompatible"
))]
mod lib {
    use super::*;

    pub struct Lib;

    // java_mcp `Discount.apply`: `price - price * pct / 100`; the v2 jar returns one less.
    #[cfg(any(feature = "acme-pricing", feature = "acme-pricing-v2"))]
    impl exports::acme::pricing::discount::Guest for Lib {
        fn apply(price: u32, pct: u32) -> u32 {
            let applied = price - price * pct / 100;
            if cfg!(feature = "acme-pricing-v2") { applied - 1 } else { applied }
        }
    }

    #[cfg(feature = "acme-pricing-incompatible")]
    impl exports::acme::pricing::discount::Guest for Lib {
        fn apply(price: u64, pct: u64) -> u64 {
            price - price * pct / 100
        }
    }

    export!(Lib with_types_in crate);
}
