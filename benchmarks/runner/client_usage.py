"""Paired Linux cgroup v2 / proc measurements during benchmark observation."""
from concurrent.futures import ThreadPoolExecutor
import json
import shutil
import subprocess
import time

# Read a small number of counters in one exec per client and boundary.
READ = """
set -eu
for f in /proc/[0-9]*/comm; do
    read -r name < "$f" || continue
    case "$name" in java|franzfer) p=${f%/comm}; break;; esac
done
test -n "$p"
for file in /proc/uptime /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.events /proc/net/dev "$p/io" "$p/status"; do
    echo ----
    cat "$file"
done
"""


def snapshot(cid, net_probe_enabled=False):
    raw = subprocess.check_output(["docker","exec",cid,"sh","-ec",READ], text=True, timeout=15)
    _, uptime, cpu, peak, events, net, io, status = raw.split("----\n")
    data = {"uptime_cs": round(float(uptime.split()[0])*100),
            "memory_peak_bytes":int(peak), "rx_bytes":0, "tx_bytes":0}
    for line in (cpu+events+io+status).splitlines():
        fields = line.split()
        if len(fields) >= 2:
            key = fields[0].rstrip(":")
            if key in {"usage_usec","throttled_usec","nr_throttled","oom_kill","read_bytes","write_bytes","VmHWM"}:
                data["rss_peak_kib" if key=="VmHWM" else key] = int(fields[1])
    for line in net.splitlines()[2:]:
        name, values = line.split(":")
        if name.strip() != "lo":
            data["rx_bytes"] += int(values.split()[0])
            data["tx_bytes"] += int(values.split()[8])
    if len(data)!=11:
        raise ValueError(f"missing resource counters: {list(data)}")
    if net_probe_enabled:
        import net_probe
        data.update(net_probe.snapshot(cid))
    return data


def sample(clients, net=False):
    with ThreadPoolExecutor(max_workers=len(clients)) as pool:
        return dict(zip(clients, pool.map(snapshot, clients.values(), [net]*len(clients))))


def observe(cmd, folder, clients, out, min_free=0, net=False):
    snapshots = {}
    with subprocess.Popen(cmd, stdout=out) as proc:
        try:
            space_check = time.monotonic()
            check = time.monotonic()+10
            while proc.poll() is None:
                if min_free and time.monotonic() >= space_check:
                    space_check = time.monotonic() + 1
                    if shutil.disk_usage(folder).free < min_free:
                        raise RuntimeError("stopping trial at host disk reserve")
                if time.monotonic() >= check:
                    states = subprocess.check_output(["docker","inspect","-f","{{.State.Running}}",*clients.values()], text=True)
                    if "false" in states:
                        (folder/"abort").touch()
                    check = time.monotonic()+10
                for step in ("before","after"):
                    if step not in snapshots and (folder/step).exists():
                        snapshots[step] = sample(clients, net)
                        (folder/(step+".json")).write_text(json.dumps(snapshots[step]))
                        (folder/(step+".ok")).touch()
                time.sleep(.025)
        except Exception:
            (folder/"abort").touch()
            raise
    return proc.returncode, snapshots


def metrics(row, role):
    a,b = (row["usage"][key][role] for key in ("before","after"))
    d = {k:b[k]-a[k] for k in a}
    seconds=d["uptime_cs"]/100
    cpu=d["usage_usec"]/1e6
    mib=1024**2
    if seconds<=0 or cpu<0 or d["oom_kill"] or seconds+.02 < row["elapsed_ns"]/1e9:
        raise ValueError("invalid resource interval")
    return [seconds,cpu,100*cpu/seconds,b["rss_peak_kib"]/1024,b["memory_peak_bytes"]/mib,
            d["read_bytes"]/mib,d["write_bytes"]/mib,d["rx_bytes"]/mib,d["tx_bytes"]/mib,
            d["throttled_usec"]/1e6,d["nr_throttled"]]
