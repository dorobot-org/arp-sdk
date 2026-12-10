fn main() {
    println!(
        "{}",
        serde_json::to_string_pretty(&robot_model::contract_schemas())
            .expect("serializable schema")
    );
}
