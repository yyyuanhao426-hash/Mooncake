# Deploy the SubMaster Watchdog

The Linux build with etcd support installs `mooncake-monitor` alongside
`mooncake_master`. Run both under the same dedicated service account. Keep the
runtime directory on local storage, owned by that account with mode `0700`.
Protect the configuration from writes by other users. Automatic mode requires
access to the etcd v3 gateway and permission for the cluster's CVM admission,
member, partition, budget, and event operations.

Start in observation mode. This sample assumes both binaries are installed
under `/opt/mooncake/bin`. Replace the addresses and cluster ID with the
deployment's values. The Master ID must match the registered RPC address and
port. Use an independent cluster ID for the fixed SubMaster layout. Startup
rejects namespaces containing old placement keys or inconsistent partition
fences, preserving those records for inspection.

```json
{
  "mode": "observe",
  "runtime_dir": "/var/lib/mooncake/watchdog",
  "cluster_id": "example",
  "master_id": "192.0.2.10:50051",
  "etcd_endpoints": [
    "http://192.0.2.20:2379",
    "http://192.0.2.21:2379",
    "http://192.0.2.22:2379"
  ],
  "master_command": [
    "/opt/mooncake/bin/mooncake_master",
    "--enable_ha=true",
    "--ha_mode=submaster",
    "--enable_oplog=true",
    "--ha_backend_type=etcd",
    "--ha_backend_connstring=192.0.2.20:2379,192.0.2.21:2379,192.0.2.22:2379",
    "--cluster_id=example",
    "--rpc_address=192.0.2.10",
    "--rpc_port=50051"
  ],
  "minimum_surviving_hosts": 3
}
```

To observe an externally managed SubMaster, start it with
`MOONCAKE_SUBMASTER_HEALTH_SOCKET=/var/lib/mooncake/watchdog/health.sock`.
Use a system service or timer running under the service account to call
`--ensure-running` periodically. It acquires the monitor's ownership lock
before launching it. The monitor in turn supervises the watchdog.

```sh
/opt/mooncake/bin/mooncake-monitor --config /etc/mooncake/watchdog.json --preflight
/opt/mooncake/bin/mooncake-monitor --config /etc/mooncake/watchdog.json --ensure-running
```

Preflight reports the remaining distinct registered hosts after excluding
the local host. The default requires three surviving hosts, so at least four
distinct hosts are needed before one can be automatically isolated. The
authoritative transaction checks current topology and eligibility at the time
of an action. Check `watchdog.log`, activity files, and probe status in observe
mode. A responsive socket, Master registration, and CVM readiness are separate
signals. Repeated samples of a qualifying fault accumulate evidence. Three
healthy samples clear it.

To enable automatic mode, set `mode` to `automatic` and arrange for the
watchdog to own Master startup. Coordinate with the existing service manager so
only one launcher can start the Master. Stop the old monitor and watchdog with
SIGTERM under the service manager and start the new configuration with
`--ensure-running`. Preserve the runtime directory and restart-budget files
during upgrades.

Before maintenance, run `--set-stopped` with the same configuration. It blocks
new actions. If `pending-isolation.json` exists, allow the watchdog to
reconcile it and check the authoritative admission record before stopping
the processes. Retain pending records whose transaction result is unknown.
After maintenance, run `--set-running` and `--ensure-running`.

Allow partition cold reset explicitly with
`MOONCAKE_SUBMASTER_ALLOW_COLD_START=1` in the Master's environment. This
authorizes recovery from a new baseline after confirmed history loss and is
independent of Watchdog restart authorization. Before switching snapshot
storage from shared to private, check that the recovery baselines for existing
nonzero compaction floors remain accessible.

Management HTTP binds to loopback by default when enabled with
`--cvm_http_port`. Write requests over another listen address require
the `MOONCAKE_CVM_ADMIN_TOKEN` Bearer credential. Configure it through the
service manager's secret mechanism.

CVM observes new member registrations for the configured stability period
before scheduling automatic rebalance. A new Leader starts its own observation
window. Closing the mutual pairing flag with MC_STANDBY_MUTUAL_PAIRING=0
withdraws existing pairings progressively. Use this setting only when you
intend to run without those standby copies.
