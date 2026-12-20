wit_bindgen::generate!({ world: "function" });

struct Function;

impl Guest for Function {
    fn add(input: Pair) -> i64 {
        i64::from(input.left) + i64::from(input.right)
    }
}

export!(Function);
