# Example robot profiles and MCP host config

Templates for the SDK's execution host. They show the **shape** of a deployment's configuration. They are not
a deployment, and no value in them is approved for any robot.

| File | What it is | Loader |
|---|---|---|
| `rebot-b601-rs.profile.json` | reBot B601-RS: an arm and its gripper, no base. A robot-exec/2 profile (`arm-exec/2` to dora-moveit's `arm_command`) | `robot_gateway.execution.robot_profile.RobotProfile.parse` |
| `tracer-mini.profile.json` | AgileX Tracer Mini: a standalone mobile base (`robot-exec/2` with `components: [base]` over `nav-exec/2` to Dora Nav) | `robot_gateway.execution.robot_profile.RobotProfile.parse` |
| `hunter-se.profile.json` | AgileX Hunter SE: a standalone mobile base (`robot-exec/2` with `components: [base]` over `nav-exec/2` to Dora Nav) | `robot_gateway.execution.robot_profile.RobotProfile.parse` |
| `vendor-spec-sim.profile.json` | Vendor-neutral `SPEC-VENDOR-NODE-V1` simulation template (`vendor-spec/1` over loopback Zenoh) | `robot_gateway.providers.vendor_spec.VendorSpecProfile.parse` |
| `host.example.json` | `mcp-adapter serve --config host.json`: one robot-exec/2 MCP host serving the B601-RS on loopback | `mcp_adapter.host.load_config` |

`services/mcp-adapter/tests/test_example_profiles.py` loads every file here with those loaders. A change that
breaks a template fails that test.

## Robot-exec/1 or /2

robot-exec/2 describes a robot made of components (`base`, `arm`, `gripper`). Standalone mobile bases
(`tracer-mini.profile.json`, `hunter-se.profile.json`) opt into `robot-exec/2` by listing `"components": [{"resource": "base", ...}]`,
so they can be served directly by `mcp-adapter serve` (`robot_v2_*` tools) to MCP clients.
Legacy base profiles without `components` keep `"schema": "robot-exec/1"` (`NavProfile.parse` refuses
`"schema": "robot-exec/2"` without `components`). `host.example.json` demonstrates an arm-only host (`rebot-b601-rs`)
without base `settings.recovery`; adding a base profile to `host.json` also requires `settings.recovery` and
`settings.max_state_age_ns`.

## Placeholders

Everything below must be replaced before a profile can drive anything. Until then the templates fail closed.

- **Tokens never appear in a file.** Each file names the environment variable that holds its token:
  - `ARP_MCP_TOKEN`: the MCP principal's bearer token (host).
  - `ARP_ARM_TOKEN`: the arm-exec/2 endpoint's credential (B601-RS profile).
  - `ARP_NAV_TOKEN`: the nav-exec/2 endpoint's credential (base profiles).

  Inline tokens are refused by the loaders.
- **Configuration digests are 64 zeros.** A zero digest never matches a running backend, so connecting refuses
  (`BACKEND_IDENTITY` for the arm's pin) instead of binding the wrong configuration. Replace each with the value of
  the deployed run:
  - the arm's capabilities pin `digest`: its `arm_api` `description_sha256`, computed offline from the arm's
    description and configuration, as its `describe` reports it;
  - a base's `execution.manifest_sha256`: the SHA-256 of the execution manifest that Dora Nav's nav-exec/2
    `describe` reports, in canonical JSON (sorted keys, no spaces).

  `services/robot-gateway/tools/pin_capabilities.py` computes a base component's pin, for a robot-exec/2 robot
  with a base and an arm.
- **`versions.package`** names the robot package revision that was tested with this profile.
- **Every threshold, TTL, budget, limit and window** is a synthetic value copied from the SDK's simulated test
  fixtures (`services/robot-gateway/tests/execution/`). These values only make the templates parse. They were not
  measured on these robots, tuned for them, or approved for them, and `"simulation": true` says so. For example,
  the stop-evidence window and gap are shorter than a real B601-RS joint-state interval, so a real arm with these
  values is never rearmed. The values used on a real robot are the integrator's decision and are recorded with its
  robot package.
- **Robot ids** (`rebot-b601-rs`, `tracer-mini`, `hunter-se`) match the robot pack names under `robots/`. The host
  listens on `http://127.0.0.1:8765/mcp/`, loopback only (the loader refuses any other address).

## Try it

```bash
cp -r examples/profiles /tmp/arp-host && cd /tmp/arp-host && mkdir -p state
python -c "from mcp_adapter.host import load_config; print(load_config('host.example.json').profiles[0]['robot_id'])"
```

`mcp-adapter serve --config host.example.json` would start the host. It never arms a robot: stop domains start
latched, and `allow_rearm` is `false`, so a rearm goes through the operator's own channel.
