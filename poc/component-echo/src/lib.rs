wit_bindgen::generate!({
    path: "wit",
    world: "echo",
});

struct Echo;

impl Guest for Echo {
    fn version() -> u32 {
        1
    }
}

export!(Echo);
