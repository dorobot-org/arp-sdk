# SPDX-License-Identifier: Apache-2.0
"""MCP adapter projection tests for robot-exec/2 continuous vla_policy (arp-sdk#8 Step 1C)."""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "services/robot-gateway/tests"))


def test_mcp_projects_vla_policy_in_robot_v2_submit_motion():
    from mcp_adapter.tools import execution_tools_v2

    tools = {t.name: t for t in execution_tools_v2()}
    submit = tools["robot_v2_submit_motion"]
    assert "vla_policy" in submit.description
    motion_branches = submit.inputSchema["$defs"]["Motion"]["oneOf"]
    vla_branches = [b for b in motion_branches if b["properties"]["kind"].get("const") == "vla_policy"]
    assert len(vla_branches) == 1
    props = vla_branches[0]["properties"]
    for key in (
        "skill",
        "policy_id",
        "tier",
        "endpoint",
        "cloud_timeout_ms",
        "handover_duration_s",
        "hold_on_revoke",
        "query_hz",
        "plan_only",
        "budget_ns",
        "valid_until",
    ):
        assert key in props, f"missing vla_policy schema field: {key}"


def test_mcp_v2_submit_vla_policy_dry_run_and_execute(tmp_path):
    from execution.test_vla_policy import MS, _arm_ready, _setup_arm_only
    from mcp_adapter.connection import ExecutionConnectionV2
    from robot_gateway.authz import Principal, StaticTokenVerifier
    from robot_gateway.execution.rpc import ExecutionRpc

    async def fake_vla_server(payload: dict) -> dict:
        clock.advance_ns(50 * MS)
        return {
            "control_epoch": payload["control_epoch"],
            "frame_seq": payload["frame_seq"],
            "edge_capture_monotonic_ns": payload["edge_capture_monotonic_ns"],
            "dt_s": 1.0 / 30.0,
            "positions": [[0.03] * 6 for _ in range(50)],
            "done": True,
        }

    clock, store, coord, _provider = _setup_arm_only(tmp_path, fake_vla_server)
    rpc = ExecutionRpc(coord, StaticTokenVerifier({"good": Principal("alice")}))

    async def run():
        conn = ExecutionConnectionV2(rpc, token="good")
        try:
            await _arm_ready(clock, coord, "b601")
            res = await conn.call("robot_v2_open_session", {"robot_id": "b601", "params": {}})
            assert not res.isError
            sess = res.structuredContent["value"]

            claimed = await conn.call(
                "robot_v2_claim",
                {"robot_id": "b601", "params": {"session_id": sess["session_id"], "resources": ["arm"]}},
            )
            assert not claimed.isError
            epoch = claimed.structuredContent["value"]["claims"][0]["control_epoch"]

            motion = {
                "kind": "vla_policy",
                "skill": "pick up the red block and place it in the bowl",
                "policy_id": "smolvla_b601_v2",
                "tier": "cloud",
                "endpoint": "http://127.0.0.1:8780/predict_chunk",
                "cloud_timeout_ms": "2000",
                "handover_duration_s": 0.25,
                "hold_on_revoke": True,
                "query_hz": 0.62,
                "plan_only": False,
                "budget_ns": "30000000000",
                "valid_until": None,
            }
            submit_params = {
                "session_id": sess["session_id"],
                "control_epoch": epoch,
                "request_id": {"namespace_id": sess["namespace_id"], "sequence": "1"},
                "definition_version": "1",
                "resource": "arm",
                "motion": motion,
            }

            # dry_run validates against the exact shared robot-exec/2 schema without executing
            dry = await conn.call("robot_v2_submit_motion", {"robot_id": "b601", "params": submit_params, "dry_run": True})
            assert not dry.isError, dry.structuredContent
            assert dry.structuredContent["value"]["dry_run"] is True
            assert dry.structuredContent["value"]["request"]["operation"]["params"]["motion"]["kind"] == "vla_policy"

            # Execute for real through MCP
            submitted = await conn.call("robot_v2_submit_motion", {"robot_id": "b601", "params": submit_params})
            assert not submitted.isError, submitted.structuredContent
            tid = submitted.structuredContent["value"]["value"]["task_id"]
            await coord.drain()
            for _ in range(30):
                clock.advance_ns(50 * MS)
                await coord.poll()
                got = await conn.call("robot_v2_get_task", {"robot_id": "b601", "params": {"task_id": tid}})
                val = got.structuredContent["value"]
                if val["phase"] == "succeeded" and val["stop_status"] == "confirmed":
                    break
                await asyncio.sleep(0.005)
            got = await conn.call("robot_v2_get_task", {"robot_id": "b601", "params": {"task_id": tid}})
            val = got.structuredContent["value"]
            assert val["phase"] == "succeeded" and val["stop_status"] == "confirmed"
            assert val["result"]["kind"] == "vla_policy"
            assert val["result"]["executed"] is True
        finally:
            await conn.close()
            store.close()

    asyncio.run(run())
