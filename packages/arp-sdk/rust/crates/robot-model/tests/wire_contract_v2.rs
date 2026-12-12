//! robot-exec/2 model contract (spec §2.2): components, limits per kind, motions, stop scope, schema bundle.
use robot_model::v2::{
    contract_schemas_v2, validate_definition_v2, ComponentKind, ComponentLimits, DeviceDefinitionV2, Motion,
    StopScope,
};
use robot_model::{validate_definition, validate_request, validate_value, SchemaVersion, SchemaVersionV2};
use serde_json::{json, Value};

fn vectors() -> Vec<Value> {
    let file: Value =
        serde_json::from_str(include_str!("../../../../contracts/execution-v2/vectors.json")).unwrap();
    file["models"].as_array().unwrap().clone()
}

fn vector(name: &str) -> Value {
    let found: Vec<Value> = vectors().into_iter().filter(|v| v["name"] == name).collect();
    assert_eq!(found.len(), 1, "{name}");
    found[0]["value"].clone()
}

fn accepts(kind: &str, value: &Value) -> bool {
    validate_value(kind, value.clone()).is_ok()
}

fn verdicts(prefix: &str) -> Vec<(String, bool, bool)> {
    vectors()
        .into_iter()
        .filter(|v| v["name"].as_str().unwrap().starts_with(prefix))
        .map(|v| {
            let name = v["name"].as_str().unwrap().to_string();
            let got = accepts(v["kind"].as_str().unwrap(), &v["value"]);
            (name, v["valid"].as_bool().unwrap(), got)
        })
        .collect()
}

fn assert_verdicts(prefix: &str) {
    let all = verdicts(prefix);
    assert!(!all.is_empty(), "{prefix}: no vectors");
    for (name, valid, got) in all {
        assert_eq!(got, valid, "{name}");
    }
}

#[test]
fn components_validate_and_order() {
    assert_verdicts("definition_");
    let value = vector("definition_base_arm_gripper");
    let definition: DeviceDefinitionV2 = serde_json::from_value(value.clone()).unwrap();
    let resources: Vec<&str> = definition.components.iter().map(|c| c.resource.as_str()).collect();
    assert_eq!(resources, ["base", "arm", "gripper"]);
    let kinds: Vec<ComponentKind> = definition.components.iter().map(|c| c.kind.clone()).collect();
    assert_eq!(kinds, [ComponentKind::MobileBase, ComponentKind::Arm, ComponentKind::Gripper]);
    let encoded = validate_value("DeviceDefinitionV2", value.clone()).unwrap();
    assert_eq!(encoded, value, "a valid definition round-trips unchanged");
    for (resources, ok) in [
        (json!(["base"]), true),
        (json!(["base", "arm"]), true),
        (json!(["base", "arm", "gripper"]), true),
        (json!(["arm", "gripper"]), true),
        (json!([]), false),
        (json!(["gripper", "arm"]), false),
        (json!(["arm", "arm"]), false),
        (json!(["base", "wheel"]), false),
    ] {
        let mut d = value.clone();
        d["operations"][1]["resources"] = resources.clone();
        assert_eq!(accepts("DeviceDefinitionV2", &d), ok, "{resources}");
    }
}

#[test]
fn an_arm_only_robot_has_no_base_and_no_speed() {
    // EPYC loopback F2 (2026-12-07): a table-top arm (B601) is a robot-exec/2 robot without a mobile base. Its
    // static_limits are zero: the robot cannot drive. A robot with a base keeps static_limits == the base's limits.
    for name in ["definition_arm_only", "definition_arm_gripper_without_base"] {
        let value = vector(name);
        assert_eq!(validate_value("DeviceDefinitionV2", value.clone()).unwrap(), value, "{name} round-trips");
        let definition: DeviceDefinitionV2 = serde_json::from_value(value).unwrap();
        assert!(definition.component("base").is_none(), "{name}");
        assert_eq!(definition.components[0].kind, ComponentKind::Arm, "{name}");
        let limits = &definition.static_limits;
        assert_eq!((limits.linear_speed_m_s, limits.angular_speed_rad_s), (0.0, 0.0), "{name}");
    }
    for name in [
        "definition_arm_only_with_linear_speed",
        "definition_arm_only_with_angular_speed",
        "definition_without_base",
        "definition_gripper_without_arm",
        "definition_static_limits_differ_from_base",
    ] {
        assert!(!accepts("DeviceDefinitionV2", &vector(name)), "{name}");
    }
}

#[test]
fn arm_limits_reject_lower_above_upper() {
    assert_verdicts("arm_limits_");
    let mut limits = vector("definition_base_arm_gripper")["components"][1]["limits"].clone();
    assert!(accepts("ComponentLimits", &limits));
    limits["arm"]["joints"][1]["lower"] = json!(2.5);
    assert!(!accepts("ComponentLimits", &limits), "j2 lower 2.5 is above its upper 2.0");
}

#[test]
fn gripper_limits_accept_arm_api_1_0_and_reject_out_of_unit_ranges() {
    assert_verdicts("gripper_");
    let filled = vector("gripper_limits_arm_api_1_0");
    let decoded: ComponentLimits = serde_json::from_value(filled.clone()).unwrap();
    assert_eq!(serde_json::to_value(&decoded).unwrap(), filled, "the arm_api 1.0 values round-trip");
    assert_eq!(validate_value("ComponentLimits", filled.clone()).unwrap(), filled);
    let empty = validate_value("ComponentLimits", json!({"gripper": {}})).unwrap();
    assert_eq!(
        empty,
        json!({"gripper": {"kind": null, "position": null, "effort": null, "command_timeout_s": null}})
    );
}

#[test]
fn units_require_m_and_rad() {
    let value = vector("definition_base_arm_gripper");
    for (units, ok) in [
        (json!({"position": "m", "angle": "rad"}), true),
        (json!({"position": "m", "angle": "rad", "linear_speed": "m/s", "angular_speed": "rad/s"}), true),
        (json!({"position": "mm", "angle": "rad"}), false),
        (json!({"position": "m", "angle": "deg"}), false),
        (json!({"angle": "rad"}), false),
        (json!({}), false),
    ] {
        let mut d = value.clone();
        d["units"] = units.clone();
        assert_eq!(accepts("DeviceDefinitionV2", &d), ok, "{units}");
    }
}

#[test]
fn motion_variants_round_trip() {
    assert_verdicts("motion_");
    let expected = [
        ("motion_move_to", ComponentKind::MobileBase),
        ("motion_arm_named", ComponentKind::Arm),
        ("motion_arm_joints", ComponentKind::Arm),
        ("motion_arm_pose", ComponentKind::Arm),
        ("motion_arm_relative", ComponentKind::Arm),
        ("motion_gripper", ComponentKind::Gripper),
        ("motion_vla_policy", ComponentKind::Arm),
        ("motion_vla_policy_edge", ComponentKind::Arm),
    ];
    for (name, kind) in expected {
        let value = vector(name);
        let motion: Motion = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(motion.component_kind(), kind, "{name}");
        assert_eq!(serde_json::to_value(&motion).unwrap(), value, "{name}");
        assert_eq!(validate_value("Motion", value.clone()).unwrap(), value, "{name}");
    }
}

#[test]
fn v1_decoder_rejects_v2_and_v2_decoder_rejects_v1() {
    let v2 = vector("definition_base_arm_gripper");
    let mut v1 = v2.clone();
    v1.as_object_mut().unwrap().remove("components");
    for op in v1["operations"].as_array_mut().unwrap() {
        op.as_object_mut().unwrap().remove("resources");
    }
    assert!(validate_definition(&serde_json::to_vec(&v1).unwrap()).is_ok(), "the v1 view is a valid v1 definition");
    assert!(validate_definition(&serde_json::to_vec(&v2).unwrap()).is_err());
    assert!(validate_definition_v2(&serde_json::to_vec(&v2).unwrap()).is_ok());
    assert!(validate_definition_v2(&serde_json::to_vec(&v1).unwrap()).is_err());
    assert!(serde_json::from_value::<SchemaVersion>(json!("robot-exec/2")).is_err());
    assert!(serde_json::from_value::<SchemaVersionV2>(json!("robot-exec/1")).is_err());
    assert_eq!(serde_json::to_value(SchemaVersionV2::V2).unwrap(), json!("robot-exec/2"));
    let request = json!({"schema": "robot-exec/2", "call_id": "c0", "robot_id": "r1",
                         "operation": {"op": "describe", "params": {}}});
    assert!(validate_request(&serde_json::to_vec(&request).unwrap()).is_err());
    assert!(!accepts("DeviceDefinition", &v2), "the v1 model name refuses a v2 definition");
    assert!(!accepts("DeviceDefinitionV2", &v1), "the v2 model name refuses a v1 definition");
}

#[test]
fn stop_scope_robot_or_resource_exactly_one() {
    assert_verdicts("stop_scope_");
    let robot: StopScope = serde_json::from_value(vector("stop_scope_robot")).unwrap();
    assert!(robot.is_robot() && robot.resource().is_none());
    let resource: StopScope = serde_json::from_value(vector("stop_scope_resource")).unwrap();
    assert!(!resource.is_robot() && resource.resource().map(|r| r.as_str()) == Some("arm"));
    assert_eq!(validate_value("StopScope", json!({"robot": true})).unwrap(), json!({"robot": true}));
    assert_eq!(validate_value("StopScope", json!({"resource": "arm"})).unwrap(), json!({"resource": "arm"}));
}

#[test]
fn results_stop_evidence_and_state_validate_per_kind() {
    assert_verdicts("result_");
    assert_verdicts("stop_evidence_");
    assert_verdicts("state_");
}

#[test]
fn every_model_vector_keeps_its_verdict() {
    let all = vectors();
    assert!(all.len() >= 80);
    for v in all {
        let got = accepts(v["kind"].as_str().unwrap(), &v["value"]);
        assert_eq!(got, v["valid"].as_bool().unwrap(), "{}", v["name"]);
    }
}

#[test]
fn schema_bundle_matches_committed_file() {
    let exported: Value =
        serde_json::from_str(include_str!("../../../../contracts/execution-v2/schema.json")).unwrap();
    assert_eq!(exported, contract_schemas_v2());
    let mut rendered = serde_json::to_string_pretty(&contract_schemas_v2()).unwrap();
    rendered.push('\n');
    assert_eq!(rendered, include_str!("../../../../contracts/execution-v2/schema.json"));
}

// ---- robot-exec/2 operations (Task 3) ----

fn wire_vectors() -> Vec<Value> {
    let file: Value =
        serde_json::from_str(include_str!("../../../../contracts/execution-v2/vectors.json")).unwrap();
    file["wire"].as_array().unwrap().clone()
}

fn request_v2(op: &str, params: Value) -> Value {
    json!({"schema": "robot-exec/2", "call_id": "c1", "robot_id": "r1",
           "operation": {"op": op, "params": params}})
}

fn submit(resource: &str, motion: Value) -> Value {
    request_v2("submit_motion", json!({"session_id": "s1", "control_epoch": "7",
        "request_id": {"namespace_id": "ns1", "sequence": "18446744073709551615"},
        "definition_version": "2", "resource": resource, "motion": motion}))
}

fn request_ok(value: &Value) -> bool {
    robot_model::v2::validate_request_v2(&serde_json::to_vec(value).unwrap()).is_ok()
}

#[test]
fn submit_motion_resource_must_match_motion_kind() {
    for (name, resource) in [
        ("motion_move_to", "base"),
        ("motion_arm_named", "arm"),
        ("motion_arm_joints", "arm"),
        ("motion_arm_pose", "arm"),
        ("motion_arm_relative", "arm"),
        ("motion_gripper", "gripper"),
        ("motion_vla_policy", "arm"),
        ("motion_vla_policy_edge", "arm"),
    ] {
        for candidate in ["base", "arm", "gripper"] {
            assert_eq!(request_ok(&submit(candidate, vector(name))), candidate == resource, "{name} on {candidate}");
        }
    }
    let mut bad = vector("motion_gripper");
    bad["position"] = json!(1.5);
    assert!(!request_ok(&submit("gripper", bad)), "the motion itself is still validated");
}

#[test]
fn claim_resources_nonempty_unique_ordered() {
    for (resources, ok) in [
        (json!(["base"]), true),
        (json!(["arm"]), true),
        (json!(["base", "arm"]), true),
        (json!(["arm", "gripper"]), true),
        (json!(["base", "arm", "gripper"]), true),
        (json!([]), false),
        (json!(["arm", "base"]), false),
        (json!(["gripper", "arm"]), false),
        (json!(["arm", "arm"]), false),
        (json!(["base", "wheel"]), false),
    ] {
        let claim = request_v2("claim", json!({"session_id": "s1", "resources": resources}));
        assert_eq!(request_ok(&claim), ok, "{resources}");
    }
    assert!(!request_ok(&request_v2("claim", json!({"session_id": "s1", "resource": "base"}))), "v1 claim shape");
}

#[test]
fn u64_max_not_truncated_v2() {
    let mut value = submit("arm", vector("motion_arm_named"));
    value["operation"]["params"]["control_epoch"] = json!("18446744073709551615");
    let decoded = robot_model::v2::validate_request_v2(&serde_json::to_vec(&value).unwrap()).unwrap();
    let encoded: Value = serde_json::from_slice(&robot_model::v2::encode_request_v2(&decoded).unwrap()).unwrap();
    assert_eq!(encoded["operation"]["params"]["request_id"]["sequence"], "18446744073709551615");
    assert_eq!(encoded["operation"]["params"]["control_epoch"], "18446744073709551615");
    assert_eq!(encoded, value);
    for overflow in [json!("18446744073709551616"), json!(17), json!("01"), json!(true)] {
        let mut v = value.clone();
        v["operation"]["params"]["control_epoch"] = overflow.clone();
        assert!(!request_ok(&v), "{overflow}");
    }
}

#[test]
fn duplicate_keys_rejected_v2() {
    use robot_model::v2::validate_request_v2;
    let raw = r#"{"schema":"robot-exec/2","call_id":"c1","call_id":"c2","robot_id":"r1","operation":{"op":"describe","params":{}}}"#;
    assert!(validate_request_v2(raw.as_bytes()).is_err());
    let nested = serde_json::to_string(&submit("arm", vector("motion_arm_named")))
        .unwrap()
        .replace(r#""name":"home""#, r#""name":"home","name":"safe""#);
    assert!(validate_request_v2(nested.as_bytes()).is_err());
    let describe = serde_json::to_string(&request_v2("describe", json!({}))).unwrap();
    assert!(validate_request_v2(describe.as_bytes()).is_ok());
    assert!(validate_request_v2(format!("{describe}{{}}").as_bytes()).is_err(), "trailing JSON");
    let padded = format!("{}{describe}", " ".repeat(robot_model::MAX_MESSAGE_BYTES));
    assert!(validate_request_v2(padded.as_bytes()).is_err(), "over 1 MiB");
}

#[test]
fn v1_only_operations_and_shapes_are_not_v2() {
    use robot_model::v2::validate_request_v2;
    let describe_v1 = json!({"schema": "robot-exec/1", "call_id": "c1", "robot_id": "r1",
                             "operation": {"op": "describe", "params": {}}});
    assert!(!request_ok(&describe_v1));
    assert!(validate_request(&serde_json::to_vec(&describe_v1).unwrap()).is_ok());
    for (op, params) in [
        ("submit_move_to", json!({})),
        ("stop", json!({"resource": "base", "stop_request_id": "stop-1"})),
        ("open_session", json!({"resource": "base"})),
    ] {
        assert!(!request_ok(&request_v2(op, params.clone())), "{op} {params}");
    }
    assert!(request_ok(&request_v2("open_session", json!({}))));
    assert!(request_ok(&request_v2("stop", json!({"scope": {"robot": true}, "stop_request_id": "stop-1"}))));
    let bare = robot_model::v2::validate_request_v2(
        serde_json::to_string(&request_v2("describe", json!({}))).unwrap().as_bytes(),
    );
    assert!(bare.is_ok());
    let mut discover = request_v2("discover", json!({}));
    discover["robot_id"] = Value::Null;
    assert!(request_ok(&discover));
    let mut describe = request_v2("describe", json!({}));
    describe["robot_id"] = Value::Null;
    assert!(!request_ok(&describe));
    assert!(validate_request_v2(b"{}").is_err());
}

#[test]
fn wire_vectors_keep_their_verdict() {
    let all = wire_vectors();
    assert!(all.len() >= 20);
    for v in all {
        let result = robot_model::v2::validate_request_v2(v["wire"].as_str().unwrap().as_bytes());
        assert_eq!(result.is_ok(), v["valid"].as_bool().unwrap(), "{}", v["name"]);
        if let Some(canonical) = v["canonical"].as_str() {
            let encoded = robot_model::v2::encode_request_v2(&result.unwrap()).unwrap();
            assert_eq!(String::from_utf8(encoded).unwrap(), canonical, "{}", v["name"]);
        }
    }
}

#[test]
fn discovery_entries_list_schemas_per_robot() {
    let definition = vector("definition_base_arm_gripper");
    for (entry, ok) in [
        (json!({"robot_id": "r1", "schemas": ["robot-exec/2"], "definition": definition}), true),
        (json!({"robot_id": "r2", "schemas": ["robot-exec/1"], "definition": null}), true),
        (json!({"robot_id": "r1", "schemas": ["robot-exec/2"], "definition": null}), false),
        (json!({"robot_id": "r2", "schemas": ["robot-exec/1"], "definition": definition}), false),
        (json!({"robot_id": "r3", "schemas": ["robot-exec/2"], "definition": definition}), false),
        (json!({"robot_id": "r1", "schemas": [], "definition": null}), false),
        (json!({"robot_id": "r1", "schemas": ["robot-exec/3"], "definition": null}), false),
        (json!({"robot_id": "r1", "schemas": ["robot-exec/1", "robot-exec/1"], "definition": null}), false),
    ] {
        assert_eq!(accepts("DiscoveryEntry", &entry), ok, "{entry}");
    }
}

#[test]
fn reply_v2_carries_its_schema() {
    let reply = json!({"schema": "robot-exec/2", "call_id": "c1", "outcome": {"status": "ok", "value": []}});
    assert!(accepts("ReplyV2", &reply));
    let mut v1 = reply.clone();
    v1["schema"] = json!("robot-exec/1");
    assert!(!accepts("ReplyV2", &v1));
    assert!(accepts("Reply", &v1));
    assert!(accepts("RequestV2", &request_v2("describe", json!({}))));
}

#[test]
fn wire_event_v2_carries_the_v2_state() {
    let state = vector("state_base_and_arm");
    let event = json!({"kind": "state", "value": state});
    assert_eq!(validate_value("WireEventV2", event.clone()).unwrap(), event);
    assert!(!accepts("WireEvent", &event), "the v1 event refuses a v2 state");
    let mut bad = event.clone();
    bad["value"]["arm"]["joints"]["positions"] = json!([0.0]);
    assert!(!accepts("WireEventV2", &bad), "the state inside is validated");
    assert!(accepts("WireEventV2", &json!({"kind": "gap", "value": {"cursor": null}})));
}

#[test]
fn an_arm_only_robot_state_is_its_arm_part_without_a_base_pose() {
    assert_verdicts("arm_state_");
    let state = vector("arm_state_robot_with_sample");
    assert_eq!(validate_value("ArmRobotStateV2", state.clone()).unwrap(), state);
    assert!(!accepts("RobotStateV2", &state), "a base robot's state needs its pose");
    let event = json!({"kind": "arm_state", "value": state});
    assert_eq!(validate_value("WireEventV2", event.clone()).unwrap(), event);
    assert!(!accepts("WireEventV2", &json!({"kind": "state", "value": vector("arm_state_robot_with_sample")})));
    let mut bad = event.clone();
    bad["value"]["arm"]["joints"]["positions"] = json!([0.0]);
    assert!(!accepts("WireEventV2", &bad), "the arm state inside is validated");
    let empty = json!({"kind": "arm_state", "value": vector("arm_state_robot_without_sample")});
    assert_eq!(validate_value("WireEventV2", empty.clone()).unwrap(), empty);
    assert!(contract_schemas_v2()["arm_state"].is_object(), "exported with the bundle");
    // The per-resource control state (P12c S1): each stop-domain resource once, its epoch a decimal string.
    let resources = &state["resources"];
    assert_eq!(resources[0], json!({"resource": "arm", "control_epoch": "3", "latched": false}));
    let mut repeated = state.clone();
    repeated["resources"][1]["resource"] = json!("arm");
    assert!(!accepts("ArmRobotStateV2", &repeated), "a resource is reported once");
}

#[test]
fn session_v2_is_robot_wide_with_ordered_claims() {
    let session = vector("session_v2_base_and_arm");
    assert_eq!(validate_value("SessionV2", session.clone()).unwrap(), session);
    assert!(!accepts("Session", &session), "a v1 session holds one resource");
    let snapshot = vector("session_snapshot_v2_released");
    assert_eq!(validate_value("SessionSnapshotV2", snapshot.clone()).unwrap(), snapshot);
}

#[test]
fn stop_snapshot_v2_robot_status_is_the_weakest_with_each_resources_own_evidence() {
    let partial = vector("stop_snapshot_v2_robot_partial");
    assert_eq!(validate_value("StopSnapshotV2", partial.clone()).unwrap(), partial);
    assert!(!accepts("StopSnapshot", &partial), "a v1 stop snapshot has one resource");
    assert_verdicts("stop_snapshot_v2_");
}

#[test]
fn task_snapshot_v2_carries_its_kinds_result_and_its_resources_own_stop_evidence() {
    assert_verdicts("task_snapshot_v2_");
    let task: robot_model::v2::TaskSnapshotV2 =
        serde_json::from_value(vector("task_snapshot_v2_arm_cancelled_with_arm_evidence")).unwrap();
    assert_eq!(task.resource.as_str(), "arm");
    assert!(matches!(task.evidence, Some(robot_model::v2::TaskEvidenceV2::Stopped(robot_model::v2::StopEvidenceV2::Arm(_)))));
}

#[test]
fn arm_and_gripper_results_carry_measured_stamped_values() {
    assert_verdicts("result_");
    for name in ["result_arm_motion", "result_arm_motion_plan_only", "result_gripper"] {
        let value = vector(name);
        assert_eq!(validate_value("TaskResult", value.clone()).unwrap(), value, "{name} round-trips");
    }
}

#[test]
fn only_the_base_component_says_whether_it_reports_rc() {
    let definition: DeviceDefinitionV2 = serde_json::from_value(vector("definition_base_arm_gripper")).unwrap();
    let reports: Vec<Option<bool>> = definition.components.iter().map(|c| c.reports_rc).collect();
    assert_eq!(reports, [Some(true), None, None]);
    for name in ["definition_base_without_reports_rc", "definition_arm_reports_rc", "definition_reports_rc_not_a_boolean"] {
        assert!(!accepts("DeviceDefinitionV2", &vector(name)), "{name}");
    }
}

#[test]
fn task_events_carry_the_v2_snapshot() {
    let task = vector("task_snapshot_v2_gripper_succeeded");
    assert!(accepts("WireEventV2", &json!({"kind": "task", "value": task})));
    let mut v1_shaped = task.clone();
    v1_shaped.as_object_mut().unwrap().remove("resource");
    assert!(!accepts("WireEventV2", &json!({"kind": "task", "value": v1_shaped})), "a v2 event is never v1-shaped");
}

#[test]
fn a_succeeded_task_always_carries_its_result_and_a_plan_only_gripper_has_one() {
    for name in ["base", "arm", "gripper"] {
        let vector_name = format!("task_snapshot_v2_{name}_succeeded_without_result");
        assert!(!accepts("TaskSnapshotV2", &vector(&vector_name)), "{vector_name}");
    }
    let plan_only = vector("result_gripper_plan_only");
    assert_eq!(validate_value("TaskResult", plan_only.clone()).unwrap(), plan_only);
    assert!(accepts("TaskSnapshotV2", &vector("task_snapshot_v2_gripper_plan_only")));
    assert_verdicts("result_gripper_");
}

#[test]
fn arm_tasks_have_their_own_dispatch_and_lease_records() {
    // Gateway-internal records of an arm or gripper task: the v2 Motion of that component, never move_to, and a
    // lease without MoveTo limits; robot-exec/1's DispatchRecord and LeaseRenewal stay MoveTo/base.
    assert_verdicts("dispatch_intent_v2_");
    assert_verdicts("dispatch_record_v2_");
    assert_verdicts("lease_renewal_v2_");
    assert!(!accepts("DispatchRecord", &vector("dispatch_record_v2_arm")), "the v1 record stays MoveTo");
    assert!(!accepts("LeaseRenewal", &vector("lease_renewal_v2_arm")), "the v1 lease keeps its limits");
}
