"""Unit tests for local SubMaster watchdog decisions."""

from contextlib import nullcontext
import io
import os
from pathlib import Path
import socket
import struct
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock, call, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import mooncake_monitor as monitor


def reply(**overrides):
    return {
        "registration": 19,
        "etcd_reachable": True,
        "leader": True,
        "business_expected": True,
        "business": 0,
        "completed": 0,
        "running": 1,
        "cvm": 0,
        "replay": 0,
    } | overrides


class ObservationTest(unittest.TestCase):
    def test_polling_socket_alone_does_not_confirm_an_instance_failure(self):
        observation = monitor.Observation(1, 5)
        for now in range(12):
            self.assertEqual(
                observation.update(now, None, None), ("socket-unavailable", False)
            )

    def test_frozen_process_requires_three_observations_and_elapsed_time(self):
        observation = monitor.Observation(1, 5)
        for now in range(5):
            self.assertEqual(
                observation.update(now, None, None, frozen=True), ("frozen", False)
            )
        self.assertEqual(
            observation.update(5, None, None, frozen=True), ("frozen", True)
        )
        observation.update(10, None, None, frozen=True)
        self.assertEqual(observation.failures, 1)

    def test_cvm_health_and_etcd_failure_take_distinct_paths(self):
        observation = monitor.Observation(1, 5)
        for now in range(7):
            self.assertFalse(observation.update(now, None, reply(replay=now))[1])
        self.assertEqual(
            observation.update(7, None, reply(replay=7)), ("cvm-stalled", True)
        )
        self.assertEqual(
            observation.update(8, None, reply(etcd_reachable=False)),
            ("etcd-unavailable", False),
        )

    def test_business_probe_and_rpc_completion_must_both_stall(self):
        observation = monitor.Observation(1, 5)
        for now in range(8):
            sample = reply(cvm=now, replay=now, completed=now)
            self.assertEqual(observation.update(now, None, sample), (None, False))
        for now in range(8, 14):
            sample = reply(cvm=now, replay=now, completed=7)
            self.assertFalse(observation.update(now, None, sample)[1])
        self.assertEqual(
            observation.update(14, None, reply(cvm=14, replay=14, completed=7)),
            ("business-stalled", True),
        )

    def test_replay_stall_reports_without_isolating_instance(self):
        observation = monitor.Observation(1, 5)
        for now in range(12):
            result = observation.update(now, None, reply(cvm=now, business=now))
        self.assertEqual(result, ("replay-stalled", False))
        for now in range(12, 15):
            self.assertEqual(
                observation.update(now, None, reply(cvm=now, business=now, replay=now)),
                (None, False),
            )
        self.assertEqual(observation.failures, 0)


class EtcdClientTest(unittest.TestCase):
    def setUp(self):
        with patch.dict(os.environ, {}, clear=True):
            self.etcd = monitor.Etcd(["http://localhost:2379/", "localhost:12379"])
        self.etcd.opener = Mock()

    def test_reads_fail_over_and_pick_up_from_the_healthy_endpoint(self):
        row = {"key": monitor.b64("/member"), "create_revision": "3"}
        fallback_result = monitor.json_value({"kvs": [row]}).encode()
        self.etcd.opener.open.side_effect = [
            OSError("first endpoint unavailable"),
            io.BytesIO(fallback_result),
            io.BytesIO(b"{}"),
        ]
        self.assertEqual(self.etcd.get("/member"), row)
        self.assertIsNone(self.etcd.get("/missing"))
        requests = [call.args[0] for call in self.etcd.opener.open.call_args_list]
        self.assertEqual(
            [request.full_url for request in requests],
            [
                "http://localhost:2379/v3/kv/range",
                "http://localhost:12379/v3/kv/range",
                "http://localhost:12379/v3/kv/range",
            ],
        )

    def test_ambiguous_write_is_not_retried(self):
        self.etcd.opener.open.side_effect = [
            OSError("reply lost"),
            io.BytesIO(b'{"succeeded":true}'),
        ]
        with self.assertRaisesRegex(OSError, "reply lost"):
            self.etcd.txn([], monitor.delete("/old-member"))
        self.etcd.opener.open.assert_called_once()
        request = self.etcd.opener.open.call_args.args[0]
        self.assertTrue(request.full_url.endswith("/v3/kv/txn"))

    def test_malformed_responses_are_rejected_after_all_endpoints_fail(self):
        self.etcd.opener.open.side_effect = [
            io.BytesIO(b'{"error":"no leader"}'),
            io.BytesIO(b"not JSON"),
        ]
        with self.assertRaisesRegex(OSError, "quorum read unavailable"):
            self.etcd.members("/cvm/cluster/submasters/")
        self.assertEqual(self.etcd.opener.open.call_count, 2)


class HealthProtocolTest(unittest.TestCase):
    def probe_reply(self, chunks):
        connection = Mock()
        connection.getsockopt.return_value = struct.pack(
            "3i", os.getpid(), os.geteuid(), os.getegid()
        )
        connection.recv.side_effect = chunks
        with (
            patch.object(monitor.socket, "socket", return_value=nullcontext(connection)),
            patch.object(monitor.secrets, "token_hex", return_value="request-nonce"),
        ):
            return monitor.probe("/unused-health.sock", os.getpid(), 1.0)

    def test_accepts_fragmented_health_reply_for_its_request(self):
        payload = monitor.json_value(
            reply(version=1, nonce="request-nonce", pid=os.getpid(), running=True)
        ).encode()
        header = struct.pack("!I", len(payload))
        result = self.probe_reply([header[:2], header[2:], payload[:3], payload[3:]])
        self.assertEqual(result["nonce"], "request-nonce")
        self.assertEqual(result["pid"], os.getpid())

    def test_rejects_mismatched_nonce_and_bad_frames(self):
        payload = monitor.json_value(
            {"version": 1, "nonce": "different-nonce", "pid": os.getpid()}
        ).encode()
        with self.assertRaisesRegex(ValueError, "reply identity mismatch"):
            self.probe_reply([struct.pack("!I", len(payload)), payload])
        with self.assertRaisesRegex(OSError, "invalid health frame"):
            self.probe_reply([struct.pack("!I", monitor.MAX_FRAME + 1)])
        with self.assertRaisesRegex(OSError, "incomplete health frame"):
            self.probe_reply([struct.pack("!I", 5), b""])

    def test_health_deadline_is_checked_before_reading(self):
        connection = Mock()
        with patch.object(monitor.time, "monotonic", return_value=11):
            with self.assertRaisesRegex(TimeoutError, "health deadline exceeded"):
                monitor.receive_exact(connection, 4, 10)
        connection.recv.assert_not_called()


class AdmissionTest(unittest.TestCase):
    def setUp(self):
        self.etcd = Mock()
        self.admission = monitor.Admission(
            self.etcd,
            {
                "cluster_id": "unit",
                "master_id": "a",
                "minimum_surviving_hosts": 1,
            },
        )

    def test_wrong_generation_never_charges_budget_or_writes(self):
        self.etcd.get.return_value = {"value": monitor.b64('{"generation":2}')}
        self.assertEqual(
            self.admission.fence({"generation": 1}, exited=False), "replaced"
        )
        self.etcd.txn.assert_not_called()

    def test_live_fence_checks_host_count_and_all_revisions_in_one_txn(self):
        admission = self.admission
        active = {
            "generation": 7,
            "state": "Allowed",
            "pid": 1000,
            "start_id": "boot:1000:20",
        }

        def kv(key, value, revision):
            return {
                "key": monitor.b64(key),
                "value": monitor.b64(monitor.json_value(value)),
                "create_revision": str(revision),
                "mod_revision": str(revision),
            }

        membership = kv(admission.member, {"host_id": "host-a"}, 10)
        self.etcd.get.side_effect = {
            admission.record: kv(admission.record, active, 10),
            admission.member: membership,
            admission.budget: kv(admission.budget, {}, 11),
        }.get
        self.etcd.members.return_value = [
            membership,
            kv(admission.member_prefix + "same-host/registration", {"host_id": "host-a"}, 21),
        ]
        pending = {
            **active,
            "revision": "10",
            "host": "host-a",
            "reason": "frozen",
            "event": "new-event",
        }
        self.assertEqual(admission.fence(pending, exited=False), "budget")
        self.etcd.txn.assert_not_called()
        peer = admission.member_prefix + "b/registration"
        self.etcd.members.return_value.append(kv(peer, {"host_id": "host-b"}, 24))
        self.etcd.txn.return_value = True
        self.assertEqual(admission.fence(pending, exited=False), "confirmed")
        compares, record, event, unregister, budget = self.etcd.txn.call_args.args
        self.assertEqual(
            {monitor.unb64(item["key"]): item["target"] for item in compares},
            {
                admission.record: "MOD",
                admission.member: "CREATE",
                admission.budget: "MOD",
                peer: "CREATE",
            },
        )
        self.assertEqual(monitor.decoded(record["request_put"])["state"], "Fenced")
        self.assertEqual(monitor.decoded(event["request_put"])["reason"], "frozen")
        self.assertEqual(
            monitor.unb64(unregister["request_delete_range"]["key"]), admission.member
        )
        self.assertEqual(monitor.decoded(budget["request_put"])["event"], "new-event")

        self.etcd.get.side_effect = {
            admission.record: kv(admission.record, active, 10),
            admission.member: None,
            admission.budget: None,
        }.get
        self.assertEqual(
            admission.fence({**pending, "revision": "0"}, exited=True), "confirmed"
        )
        event = self.etcd.txn.call_args.args[2]["request_put"]
        self.assertEqual(monitor.decoded(event)["registration_revision"], "10")

    def test_fencing_an_unregistered_launch_needs_no_host_budget(self):
        admission = self.admission
        value = {
            "generation": 2,
            "state": "Starting",
            "pid": 1000,
            "start_id": "this-launch",
        }
        row = {"value": monitor.b64(monitor.json_value(value)), "mod_revision": "12"}
        self.etcd.get.side_effect = {admission.record: row, admission.member: None}.get
        self.etcd.txn.return_value = True
        pending = {
            **value,
            "reason": "startup-no-response",
            "revision": "0",
            "event": "e",
        }
        self.assertEqual(admission.fence(pending, exited=False), "confirmed")
        self.etcd.members.assert_not_called()
        event = self.etcd.txn.call_args.args[2]["request_put"]
        self.assertEqual(monitor.decoded(event)["registration_revision"], "0")

    def test_open_handoff_holds_same_id_until_owner_changes(self):
        record = {"state": "Fenced", "reason": "frozen"}

        current_owner = "a"

        def rows(prefix):
            if prefix == self.admission.member_prefix:
                return [{"key": monitor.b64(prefix + "b/registration")}]
            return [
                {
                    "key": monitor.b64(prefix + "0007/ready"),
                    "value": monitor.b64("ready"),
                },
                {
                    "key": monitor.b64(prefix + "0007/assignment"),
                    "value": monitor.b64(monitor.json_value({"primary_id": current_owner})),
                },
            ]

        self.etcd.members.side_effect = rows
        self.assertTrue(self.admission.handoff_pending(record, 10))
        self.etcd.members.assert_called_with(self.admission.partition_prefix)
        self.etcd.members.reset_mock()
        self.assertTrue(self.admission.handoff_pending(record, 12))
        self.etcd.members.assert_not_called()
        current_owner = "b"
        self.assertFalse(self.admission.handoff_pending(record, 15))

    def test_last_member_can_return_after_live_fencing(self):
        record = {"state": "Fenced", "reason": "frozen"}
        self.etcd.members.return_value = []
        self.assertFalse(self.admission.handoff_pending(record, 15))


    def test_prepare_advances_the_fenced_generation_with_a_membership_compare(self):
        admission = self.admission
        old = {"state": "Fenced", "generation": 4}
        row = {"value": monitor.b64(monitor.json_value(old)), "mod_revision": "21"}
        self.etcd.get.side_effect = {admission.record: row, admission.member: None}.get
        self.etcd.txn.return_value = True
        self.assertTrue(admission.prepare("test-start-token"))
        conditions, operation = self.etcd.txn.call_args.args
        self.assertEqual(conditions, [
            monitor.compare(admission.record, row), monitor.compare(admission.member, None)
        ])
        prepared = monitor.decoded(operation["request_put"])
        self.assertEqual(prepared["state"], "Starting")
        self.assertEqual(prepared["generation"], 5)

    def test_prepare_preserves_an_already_allowed_launch(self):
        admission = self.admission
        active = {"state": "Allowed", "generation": 2}
        self.etcd.get.return_value = {
            "value": monitor.b64(monitor.json_value(active)),
            "mod_revision": "19",
        }
        self.assertFalse(admission.prepare("another-attempt"))
        self.etcd.txn.assert_not_called()
        self.assertFalse(admission.handoff_pending(active, 1))


    def test_bind_launch_rejects_wrong_token_before_using_record_revision(self):
        admission = self.admission
        self.etcd.get.return_value = None
        self.etcd.txn.return_value = True
        self.assertTrue(admission.prepare("token-for-this-generation"))
        starting = monitor.decoded(self.etcd.txn.call_args.args[1]["request_put"])
        row = {"value": monitor.b64(monitor.json_value(starting)), "mod_revision": "23"}
        self.etcd.get.return_value = row
        self.etcd.txn.reset_mock()

        with patch.dict(os.environ, {"MOONCAKE_SUBMASTER_ADMISSION_TOKEN": "stale-token"}):
            self.assertFalse(admission.bind_launch(123, "launch-a"))
        self.etcd.txn.assert_not_called()

        with patch.dict(
            os.environ, {"MOONCAKE_SUBMASTER_ADMISSION_TOKEN": "token-for-this-generation"}
        ):
            self.assertTrue(admission.bind_launch(123, "launch-a"))
        conditions, operation = self.etcd.txn.call_args.args
        self.assertEqual(conditions, [monitor.compare(admission.record, row)])
        bound = monitor.decoded(operation["request_put"])
        self.assertEqual((bound["pid"], bound["start_id"]), (123, "launch-a"))


class SupervisorTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.config = self.root / "config.json"

    def supervisor(self, **overrides):
        monitor.atomic_write(
            self.config,
            {"runtime_dir": str(self.root / "instance"), **overrides},
        )
        return monitor.Supervisor(self.config)

    def test_invalid_configuration_fails_before_start(self):
        configurations = [
            ({"mode": "invalid"}, "mode must be observe or automatic"),
            ({"mode": "automatic"}, "requires master_command and etcd_endpoints"),
            ({"minimum_surviving_hosts": 0}, "hosts must be positive"),
            ({"probe_timeout_seconds": 2}, "probe timeout"),
            ({"startup_timeout_seconds": 3}, "startup timeout"),
        ]
        for overrides, message in configurations:
            with self.subTest(overrides=overrides):
                with self.assertRaisesRegex(ValueError, message):
                    self.supervisor(**overrides)

    def test_restart_gate_fences_exited_generation_before_spawning(self):
        supervisor = self.supervisor()
        supervisor.spawn = Mock()
        supervisor.admission = Mock()
        supervisor.admission.status.return_value = {
            "state": "Allowed",
            "generation": 3,
            "pid": 123,
            "start_id": "boot-43",
        }
        supervisor.admission.etcd.get.return_value = {"create_revision": "9"}
        budget = Mock()
        supervisor.request_start(budget, 22)
        (pending,) = supervisor.admission.fence.call_args.args
        self.assertEqual(supervisor.admission.fence.call_args.kwargs, {"exited": True})
        self.assertEqual(pending["revision"], "9")
        self.assertEqual(pending["generation"], 3)
        supervisor.spawn.assert_not_called()
        budget.record.assert_not_called()

    def test_start_requires_handoff_and_restart_budget(self):
        supervisor = self.supervisor()
        supervisor.spawn = Mock()
        supervisor.report = Mock()
        supervisor.admission = Mock()
        supervisor.admission.status.return_value = {"state": "Fenced"}
        budget = Mock()
        supervisor.admission.handoff_pending.return_value = True
        supervisor.request_start(budget, 31)
        supervisor.report.assert_called_with("awaiting-partition-handoff", False, 31)
        budget.available.assert_not_called()

        supervisor.admission.handoff_pending.return_value = False
        budget.available.return_value = False
        supervisor.request_start(budget, 32)
        supervisor.report.assert_called_with("master-restart-budget", False, 32)
        supervisor.admission.prepare.assert_not_called()
        supervisor.spawn.assert_not_called()

    def test_admitted_start_transfers_lock_and_charges_budget(self):
        supervisor = self.supervisor()
        supervisor.spawn = Mock()
        supervisor.admission = Mock()
        supervisor.admission.status.return_value = {}
        supervisor.admission.handoff_pending.return_value = False
        supervisor.admission.prepare.return_value = True
        budget = Mock()
        budget.available.return_value = True
        supervisor.request_start(budget, 47)

        budget.record.assert_called_once_with(47)
        (args,) = supervisor.spawn.call_args.args
        kwargs = supervisor.spawn.call_args.kwargs
        self.assertIn("--launch-master", args)
        (fd,) = kwargs["pass_fds"]
        (token,) = supervisor.admission.prepare.call_args.args
        self.assertEqual(kwargs["env"]["MOONCAKE_MASTER_LOCK_FD"], str(fd))
        self.assertEqual(kwargs["env"]["MOONCAKE_SUBMASTER_ADMISSION_TOKEN"], token)
        self.assertEqual(
            kwargs["env"]["MOONCAKE_SUBMASTER_HEALTH_SOCKET"], str(supervisor.socket)
        )


    def test_pending_isolation_is_retried_before_requesting_start(self):
        supervisor = self.supervisor(
            mode="automatic",
            master_command=["unused"],
            etcd_endpoints=["localhost"],
            cluster_id="cluster",
            master_id="master-a",
        )
        supervisor.isolate = Mock()
        supervisor.request_start = Mock()
        record = {"pid": 123, "generation": 2, "launched": 0, "ticks": 1,
                  "boot": monitor.BOOT_ID, "executable": "/unused"}
        monitor.atomic_write(supervisor.directory / "master.json", record)
        monitor.atomic_write(supervisor.directory / "pending-isolation.json", {})
        with (
            patch.dict(os.environ, {"MOONCAKE_WATCHDOG_LOCK_FD": "42"}),
            patch.object(monitor, "STOP", False),
            patch.object(monitor.os, "set_inheritable"),
            patch.object(monitor, "Etcd"),
            patch.object(
                monitor.time, "sleep", side_effect=lambda _: monitor.stop(0, None)
            ),
        ):
            supervisor.watchdog()
        supervisor.isolate.assert_called_once_with(record, None)
        supervisor.request_start.assert_not_called()

    def test_watchdog_observe_mode_reports_but_does_not_isolate(self):
        supervisor = self.supervisor()
        supervisor.observation.update = Mock(return_value=("cvm-stalled", True))
        supervisor.observation.failures = 3
        supervisor.isolate = Mock()
        supervisor.report = Mock()
        record = {"pid": 123, "launched": 0, "ticks": 1,
                  "boot": monitor.BOOT_ID, "executable": "/unused"}
        monitor.atomic_write(supervisor.directory / "master.json", record)
        with (
            patch.dict(os.environ, {"MOONCAKE_WATCHDOG_LOCK_FD": "42"}),
            patch.object(monitor, "STOP", False),
            patch.object(monitor.os, "set_inheritable"),
            patch.object(monitor, "probe", side_effect=OSError("socket unavailable")),
            patch.object(monitor, "matches", return_value=True),
            patch.object(monitor, "paused_threads", return_value=False),
            patch.object(
                monitor.time, "sleep", side_effect=lambda _: monitor.stop(0, None)
            ),
        ):
            supervisor.observation.ready = True
            supervisor.watchdog()
        supervisor.report.assert_called_once()
        self.assertEqual(supervisor.report.call_args.args[:2], ("cvm-stalled", True))
        supervisor.isolate.assert_not_called()

    def test_isolation_requires_an_exact_launch_identity(self):
        supervisor = self.supervisor()
        supervisor.admission = Mock()
        supervisor.admission.status.return_value = {
            "state": "Allowed",
            "generation": 9,
            "pid": 123,
            "start_id": "old",
        }
        with (
            patch.object(monitor, "checked_pidfd", return_value=nullcontext(42)),
            patch.object(monitor.signal, "pidfd_send_signal") as signals,
        ):
            supervisor.isolate({"pid": 123, "start_id": "new"}, None)
        signals.assert_not_called()
        supervisor.admission.fence.assert_not_called()

    def test_isolation_resumes_only_the_unchanged_locally_stopped_launch(self):
        record = {"pid": 123, "start_id": "same"}
        admission = {"state": "Allowed", "generation": 2, **record}
        for result, status_after, expected_signals in [
            ("confirmed", admission, [monitor.signal.SIGSTOP, monitor.signal.SIGKILL]),
            ("budget", admission, [monitor.signal.SIGSTOP, monitor.signal.SIGCONT]),
            ("replaced", {**admission, "generation": 3}, [monitor.signal.SIGSTOP]),
        ]:
            with self.subTest(result=result):
                supervisor = self.supervisor()
                supervisor.admission = Mock()
                supervisor.admission.host.return_value = "host-a"
                supervisor.admission.etcd.get.return_value = None
                supervisor.admission.status.side_effect = [admission, status_after]
                supervisor.admission.fence.side_effect = ["prepared", result]
                with (
                    patch.object(monitor, "checked_pidfd", return_value=nullcontext(42)),
                    patch.object(monitor, "paused_threads", side_effect=[False, True, True]),
                    patch.object(monitor.signal, "pidfd_send_signal") as signals,
                ):
                    supervisor.isolate(record, {"generation": 2}, "cvm-stalled")

                self.assertEqual(
                    signals.call_args_list, [call(42, sig) for sig in expected_signals]
                )
                self.assertEqual(
                    supervisor.admission.fence.call_args_list[0].kwargs,
                    {"exited": False, "dry_run": True},
                )
                self.assertFalse((supervisor.directory / "pending-isolation.json").exists())

    def test_stopping_prevents_monitor_spawn_until_running_again(self):
        supervisor = self.supervisor()
        supervisor.spawn = Mock()
        supervisor.set_stopped()
        supervisor.ensure_running()
        supervisor.spawn.assert_not_called()
        supervisor.set_running()
        supervisor.spawn.assert_called_once()
        self.assertIn("--monitor", supervisor.spawn.call_args.args[0])
        self.assertFalse(supervisor.stopped())


    def test_master_launch_binds_before_exec_and_transfers_the_lifetime_lock(self):
        command = ["/usr/bin/true", "--placeholder"]
        supervisor = self.supervisor(
            mode="automatic", master_command=command, etcd_endpoints=["localhost"],
            cluster_id="cluster", master_id="master-a",
        )
        with (
            patch.dict(os.environ, {"MOONCAKE_MASTER_LOCK_FD": "42"}),
            patch.object(monitor, "Etcd"),
            patch.object(monitor, "Admission") as admission,
            patch.object(monitor.os, "set_inheritable") as inheritable,
            patch.object(monitor.os, "execv") as execute,
        ):
            admission.return_value.bind_launch.return_value = False
            with self.assertRaisesRegex(RuntimeError, "expected admission"):
                supervisor.launch_master()
            execute.assert_not_called()
            inheritable.assert_not_called()

            os.environ["MOONCAKE_MASTER_LOCK_FD"] = "42"
            admission.return_value.bind_launch.return_value = True
            supervisor.launch_master()
            record = monitor.read_state(supervisor.directory / "master.json")
            self.assertEqual(os.environ["MOONCAKE_SUBMASTER_START_ID"], record["start_id"])
            self.assertEqual(os.environ["MOONCAKE_SUBMASTER_MASTER_LOCK_FD"], "42")

        inheritable.assert_called_once_with(42, True)
        execute.assert_called_once_with(os.path.realpath(command[0]), command)
        admission.return_value.bind_launch.assert_called_with(record["pid"], record["start_id"])

    def test_monitor_hands_watchdog_lock_to_child(self):
        supervisor = self.supervisor()
        supervisor.spawn = Mock()
        with (
            patch.dict(os.environ, {"MOONCAKE_MONITOR_LOCK_FD": "42"}),
            patch.object(monitor, "STOP", False),
            patch.object(monitor.os, "set_inheritable"),
            patch.object(
                monitor.time, "sleep", side_effect=lambda _: monitor.stop(0, None)
            ),
        ):
            supervisor.monitor()
        supervisor.spawn.assert_called_once()
        self.assertIn("--watchdog", supervisor.spawn.call_args.args[0])
        kwargs = supervisor.spawn.call_args.kwargs
        (fd,) = kwargs["pass_fds"]
        self.assertEqual(kwargs["env"]["MOONCAKE_WATCHDOG_LOCK_FD"], str(fd))

    def test_command_reports_invalid_configuration_as_failure(self):
        config = str(self.config)
        monitor.atomic_write(
            self.config, {"runtime_dir": str(self.root / "instance"), "mode": "invalid"}
        )
        with (
            patch.object(sys, "argv", ["monitor", "--config", config, "--set-stopped"]),
            patch.object(monitor.signal, "signal"),
            self.assertLogs(monitor.LOG, level="ERROR"),
        ):
            self.assertEqual(monitor.main(), 1)

        monitor.atomic_write(self.config, {"runtime_dir": str(self.root / "instance")})
        with (
            patch.object(sys, "argv", ["monitor", "--config", config, "--set-stopped"]),
            patch.object(monitor.signal, "signal"),
        ):
            self.assertEqual(monitor.main(), 0)
        self.assertTrue((self.root / "instance" / "Stopped").exists())

    def test_start_does_not_bypass_stop_marker_or_live_process_lock(self):
        supervisor = self.supervisor()
        supervisor.admission = Mock()
        budget = Mock()
        supervisor.set_stopped()
        supervisor.request_start(budget, 31)
        supervisor.admission.status.assert_not_called()
        (supervisor.directory / "Stopped").unlink()
        with monitor.lock(supervisor.directory / "master.lock") as locked:
            self.assertIsNotNone(locked)
            supervisor.request_start(budget, 32)
        supervisor.admission.status.assert_not_called()
        budget.available.assert_not_called()


class LocalStateTest(unittest.TestCase):
    def test_restart_budget_survives_watchdog_restart_and_host_boot(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "budget.json"
            budget = monitor.RestartBudget(path)
            self.assertTrue(budget.available(100))
            budget.record(100)
            self.assertFalse(monitor.RestartBudget(path).available(101))
            budget.record(102)
            budget.record(106)
            self.assertFalse(budget.available(110))
            self.assertTrue(budget.available(700))
            monitor.atomic_write(path, {"boot": "previous", "attempts": [1, 2, 3]})
            self.assertFalse(budget.available(1))
            self.assertTrue(budget.available(601))

    def test_pidfd_rejects_stale_process_identity(self):
        current = monitor.identity(os.getpid(), os.readlink("/proc/self/exe"))
        with monitor.checked_pidfd(current) as fd:
            self.assertIsNotNone(fd)
        with monitor.checked_pidfd({**current, "ticks": current["ticks"] + 1}) as fd:
            self.assertIsNone(fd)

    def test_socket_rejects_wrong_peer(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "health.sock"
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
                server.bind(str(path))
                server.listen()

                def accept():
                    connection, _ = server.accept()
                    connection.close()

                thread = threading.Thread(target=accept)
                thread.start()
                try:
                    with self.assertRaisesRegex(OSError, "peer identity"):
                        monitor.probe(path, os.getpid() + 1, 0.2)
                finally:
                    thread.join(timeout=1)


if __name__ == "__main__":
    unittest.main()
