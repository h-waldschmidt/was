// Schema generation runs on the build host. The guest only includes the JSON.
#[allow(dead_code)]
#[path = "src/types.rs"]
mod types;

fn main() {
    println!("cargo:rerun-if-changed=src/types.rs");
    let schema = serde_json::json!({
        "input": schemars::schema_for!(types::Batch),
        "output": schemars::schema_for!(types::Summary),
    });
    let path = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(path.join("schema.json"), schema.to_string()).unwrap();
}
