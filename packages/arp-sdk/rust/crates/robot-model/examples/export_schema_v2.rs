//! Print the robot-exec/2 schema bundle as committed in contracts/execution-v2/schema.json:
//! `cargo run -p robot-model --example export_schema_v2 > ../contracts/execution-v2/schema.json`
fn main() {
    let mut rendered = serde_json::to_string_pretty(&robot_model::v2::contract_schemas_v2()).unwrap();
    rendered.push('\n');
    print!("{rendered}");
}
