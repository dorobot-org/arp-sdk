use robot_model::validate_request;
use serde_json::{json, Value};

fn request() -> Value {
    json!({"schema":"robot-exec/1", "call_id":"c1", "robot_id":"r1",
    "operation":{"op":"submit_move_to", "params":{
        "session_id":"s1", "control_epoch":"7",
        "request_id":{"namespace_id":"ns1","sequence":"18446744073709551615"},
        "definition_version":"1", "resource":"base", "motion":{
            "frame":"map", "x":1.0, "y":2.0, "yaw":null,
            "mode":"static_target", "observation":null,
            "limits":{"linear_speed_m_s":0.2,"angular_speed_rad_s":0.3},
            "budget_ns":"1000000000", "valid_until":null
        }
    }}})
}

#[test]
fn accepts_static_target_without_fabricated_observation() {
    let raw = serde_json::to_vec(&request()).unwrap();
    assert!(
        validate_request(&raw).is_ok(),
        "a valid request must be accepted"
    );
}

#[test]
fn uint64_max_is_not_truncated() {
    let raw = serde_json::to_vec(&request()).unwrap();
    let decoded = validate_request(&raw).expect("valid max sequence");
    let v = serde_json::to_value(decoded).unwrap();
    assert_eq!(
        v["operation"]["params"]["request_id"]["sequence"],
        "18446744073709551615"
    );
}

#[test]
fn rejects_out_of_range_boolean_and_numeric_sequence() {
    for sequence in [
        json!("18446744073709551616"),
        json!(true),
        json!(17),
        json!("01"),
        json!("-1"),
    ] {
        let mut r = request();
        r["operation"]["params"]["request_id"]["sequence"] = sequence;
        assert!(validate_request(&serde_json::to_vec(&r).unwrap()).is_err());
    }
}

#[test]
fn rejects_unknown_schema_fields_and_invalid_motion() {
    for (pointer, value) in [
        ("/schema", json!("robot-exec/2")),
        ("/operation/params/motion/frame", json!("")),
        ("/operation/params/definition_version", json!("")),
        ("/operation/params/motion/mode", json!("observation_bound")),
        ("/operation/params/motion/budget_ns", json!("0")),
        ("/operation/params/motion/x", Value::Null),
        (
            "/operation/params/motion/limits/linear_speed_m_s",
            json!(-0.1),
        ),
    ] {
        let mut r = request();
        *r.pointer_mut(pointer).unwrap() = value;
        assert!(
            validate_request(&serde_json::to_vec(&r).unwrap()).is_err(),
            "{pointer}"
        );
    }
    let mut r = request();
    r["operation"]["params"]["motion"]["unrecognized_limit"] = json!(1);
    assert!(validate_request(&serde_json::to_vec(&r).unwrap()).is_err());
}

#[test]
fn rejects_duplicate_keys_and_trailing_json() {
    let raw = serde_json::to_string(&request()).unwrap();
    let duplicate = raw.replace("\"x\":1.0", "\"x\":1.0,\"x\":2.0");
    assert_ne!(raw, duplicate);
    assert!(validate_request(duplicate.as_bytes()).is_err());
    assert!(validate_request(format!("{raw} {{}}").as_bytes()).is_err());
}

#[test]
fn rejects_non_finite_wire_numbers() {
    let raw = serde_json::to_string(&request()).unwrap();
    for value in ["NaN", "Infinity", "-Infinity", "1e9999"] {
        assert!(validate_request(
            raw.replace("\"x\":1.0", &format!("\"x\":{value}"))
                .as_bytes()
        )
        .is_err());
    }
}

#[test]
fn omitted_yaw_is_none_not_zero() {
    let mut r = request();
    r["operation"]["params"]["motion"]
        .as_object_mut()
        .unwrap()
        .remove("yaw");
    let decoded = validate_request(&serde_json::to_vec(&r).unwrap()).unwrap();
    let encoded = robot_model::encode_request(&decoded).unwrap();
    assert!(
        serde_json::from_slice::<Value>(&encoded).unwrap()["operation"]["params"]["motion"]["yaw"]
            .is_null()
    );
}

#[test]
fn encoding_matches_independent_describe_vector() {
    let bytes=br#"{"schema":"robot-exec/1","call_id":"c0","robot_id":"r1","operation":{"op":"describe","params":{}}}"#;
    let decoded = validate_request(bytes).unwrap();
    assert_eq!(robot_model::encode_request(&decoded).unwrap(), bytes);
}

#[test]
fn semantic_bytes_normalize_negative_zero_and_exclude_session_identity() {
    let mut motion = request()["operation"]["params"]["motion"].clone();
    motion["x"] = json!(-0.0);
    let a = serde_json::from_value(motion.clone()).unwrap();
    motion["x"] = json!(0.0);
    let b = serde_json::from_value(motion.clone()).unwrap();
    assert_eq!(
        robot_model::semantic_bytes(&a).unwrap(),
        robot_model::semantic_bytes(&b).unwrap()
    );
    motion["x"] = json!(1.0);
    let c = serde_json::from_value(motion).unwrap();
    assert_ne!(
        robot_model::semantic_bytes(&a).unwrap(),
        robot_model::semantic_bytes(&c).unwrap()
    );
}

#[test]
fn definition_requires_version_and_frames_separate_from_online_state() {
    let mut definition = json!({"robot_id":"r1","definition_version":"1","backend_versions":{"nav":"test"},
        "operations":[],"frames":["map"],"units":{"position":"m","angle":"rad"},
        "static_limits":{"linear_speed_m_s":0.2,"angular_speed_rad_s":0.3}});
    assert!(robot_model::validate_definition(&serde_json::to_vec(&definition).unwrap()).is_ok());
    definition["definition_version"] = json!("");
    assert!(robot_model::validate_definition(&serde_json::to_vec(&definition).unwrap()).is_err());
    definition["definition_version"] = json!("1");
    definition["frames"] = json!([]);
    assert!(robot_model::validate_definition(&serde_json::to_vec(&definition).unwrap()).is_err());
    definition["frames"] = json!(["map"]);
    definition["online"] = json!(true);
    assert!(robot_model::validate_definition(&serde_json::to_vec(&definition).unwrap()).is_err());
}

#[test]
fn native_non_finite_motion_cannot_serialize_as_null() {
    let mut r = validate_request(&serde_json::to_vec(&request()).unwrap()).unwrap();
    if let robot_model::Operation::SubmitMoveTo { motion, .. } = &mut r.operation {
        motion.x = f64::NAN;
        assert!(robot_model::semantic_bytes(motion).is_err());
    } else {
        panic!("wrong variant");
    }
    assert!(robot_model::encode_request(&r).is_err());
}

#[test]
fn schema_roundtrip_keeps_service_and_control_epoch_distinct() {
    let value = json!({"handle":{"robot_id":"r1","task_id":"t1","service_epoch":"service-a"},
        "phase":"cancelled","stop_status":"unknown","control_epoch":"42","backend_goal_id":"g1",
        "cursor":{"service_epoch":"service-b","event_seq":"9007199254740993"},"evidence":null,"error":null});
    let snapshot: robot_model::TaskSnapshot =
        robot_model::decode_strict(&serde_json::to_vec(&value).unwrap()).unwrap();
    assert_eq!(snapshot.control_epoch.0, 42);
    assert_eq!(snapshot.cursor.event_seq.0, 9_007_199_254_740_993);
    assert_eq!(snapshot.handle.service_epoch.as_str(), "service-a");
    assert_eq!(snapshot.cursor.service_epoch.as_str(), "service-b");
    assert_eq!(snapshot.stop_status, robot_model::StopStatus::Unknown);
}

#[test]
fn definition_rejects_wrong_units_and_empty_permission() {
    let mut d = json!({"robot_id":"r1","definition_version":"1","backend_versions":{},
        "operations":[],"frames":["map"],"units":{"position":"mm","angle":"degrees"},
        "static_limits":{"linear_speed_m_s":0.2,"angular_speed_rad_s":0.3}});
    assert!(robot_model::validate_definition(&serde_json::to_vec(&d).unwrap()).is_err());
    d["units"] = json!({"position":"m","angle":"rad"});
    d["operations"] = json!([{"name":"move_to","description":"Move in map frame","input_schema":{},"result_schema":{},
        "observation_policy":"static_target","required_permissions":[""]}]);
    assert!(robot_model::validate_definition(&serde_json::to_vec(&d).unwrap()).is_err());
}

#[test]
fn describe_stays_valid_but_unknown_fields_and_robotless_motion_do_not() {
    let mut r = request();
    r["principal"] = json!("admin");
    assert!(validate_request(&serde_json::to_vec(&r).unwrap()).is_err());
    r.as_object_mut().unwrap().remove("principal");
    r["robot_id"] = Value::Null;
    assert!(validate_request(&serde_json::to_vec(&r).unwrap()).is_err());
    let discovery = json!({"schema":"robot-exec/1","call_id":"c1","robot_id":null,"operation":{"op":"discover","params":{}}});
    assert!(validate_request(&serde_json::to_vec(&discovery).unwrap()).is_ok());
}

#[test]
fn independent_file_vectors_and_exported_schema_are_current() {
    let fixtures: Value = serde_json::from_str(include_str!(
        "../../../../contracts/execution-v1/vectors.json"
    ))
    .unwrap();
    for vector in fixtures.as_array().unwrap() {
        let result = validate_request(vector["wire"].as_str().unwrap().as_bytes());
        assert_eq!(
            result.is_ok(),
            vector["valid"].as_bool().unwrap(),
            "{}",
            vector["name"]
        );
        if let Some(wire) = vector["canonical"].as_str() {
            assert_eq!(
                robot_model::encode_request(&result.unwrap()).unwrap(),
                wire.as_bytes()
            );
        }
    }
    let exported: Value = serde_json::from_str(include_str!(
        "../../../../contracts/execution-v1/schema.json"
    ))
    .unwrap();
    assert_eq!(exported, robot_model::contract_schemas());
}

#[test]
fn arrival_distance_handles_extreme_finite_values_without_squaring_overflow() {
    let result = json!({
        "goal":{"frame":"map","x":0.0,"y":0.0,"yaw":null},
        "final_pose":{"frame":"map","x":3.0,"y":4.0,"yaw":0.0,"source_id":"pose",
            "source_timestamp":{"value_ns":"1","clock_domain":"boot","uncertainty_ns":"0"}},
        "tolerance":{"position_m":5.0,"yaw_rad":0.1},
        "completed_at":{"value_ns":"2","clock_domain":"boot","uncertainty_ns":"0"},
        "basis":"test-controller"});
    for scale in [1.0, 1e200, 1e-200] {
        let mut v = result.clone();
        v["final_pose"]["x"] = json!(3.0 * scale);
        v["final_pose"]["y"] = json!(4.0 * scale);
        v["tolerance"]["position_m"] = json!(5.0 * scale);
        assert!(robot_model::validate_value("NavigationResult", v.clone()).is_ok());
        v["tolerance"]["position_m"] = json!(4.9 * scale);
        assert!(robot_model::validate_value("NavigationResult", v).is_err());
    }
    let mut v = result.clone();
    v["goal"]["x"] = json!(f64::MAX);
    v["final_pose"]["x"] = json!(-f64::MAX);
    v["tolerance"]["position_m"] = json!(f64::MAX);
    assert!(robot_model::validate_value("NavigationResult", v).is_err());
    let mut v = result;
    v["goal"]["yaw"] = json!(f64::MAX);
    v["final_pose"]["yaw"] = json!(-f64::MAX);
    assert!(robot_model::validate_value("NavigationResult", v).is_err());
}
