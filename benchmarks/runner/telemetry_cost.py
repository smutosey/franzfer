"""Kafka-only cost of histogram buckets and OTLP. Run with --load on smokec."""
import argparse
from contextlib import contextmanager, ExitStack
import json
from pathlib import Path
import secrets
import time

import matched

OTEL = "otel/opentelemetry-collector:0.135.0"
BASE = dict(profile="standard", kafka_fetch_backoff_ms=10, kafka_fetch_partition_kib=4160,
            capture_batch_files=32, capture_batch_bytes=16*1024**2, receive_workers=16,
            move_on_delivery=True, monitor="127.0.0.1:19090")


class Export:
    def __init__(self, mode):
        self.mode = mode

    @contextmanager
    def collectors(self, docker, clients, tmp):
        with ExitStack() as children:
            if self.mode == "full":
                config = tmp.resolve()/"otel.yaml"
                config.write_text("""receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:4318}
exporters:
  debug: {verbosity: basic}
service:
  pipelines:
    traces: {receivers: [otlp], exporters: [debug]}
""")
                for cid in clients.values():
                    ident = docker("run", "-d", "--pull=never", "--network", "container:"+cid,
                                   "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
                                   "-v", f"{config}:/otel.yaml:ro", OTEL, "--config=/otel.yaml")
                    children.callback(docker, "rm", "-fv", ident)
                    docker("exec", cid, "python3", "-c", """import socket, time
for _ in range(50):
    try:
        socket.create_connection(('127.0.0.1',4318), 1).close()
        break
    except OSError:
        time.sleep(.1)
else:
    raise RuntimeError('collector did not start')""")
            yield

    def snapshot(self, docker, clients):
        # Resource collection has finished. Include the warmup and let OTLP drain.
        time.sleep(1)
        result = {}
        for role, cid in clients.items():
            raw = docker("exec", cid, "python3", "-c",
                         "from urllib.request import urlopen;print(urlopen('http://127.0.0.1:19090/metrics',timeout=5).read().decode())")
            items = dict(line.split() for line in raw.splitlines() if line.startswith("franzfer_spans_"))
            result[role] = {k:int(items[f"franzfer_spans_{k}_total"]) for k in ("exported","dropped")}
            if self.mode == "full" and not result[role]["exported"]:
                raise RuntimeError("no spans exported")
        return {"profile":self.mode, "including_warmup":result,
                "collector":OTEL if self.mode == "full" else None}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--load", action="store_true", required=True)
    parser.add_argument("--profiles", nargs="+", choices=("minimal","metrics","full"),
                        default=["minimal","metrics","full"])
    args = parser.parse_args()
    dest = matched.ROOT/".local"/("telemetry-"+secrets.token_hex(6))
    dest.mkdir()
    print(dest, flush=True)
    for i, mode in enumerate(args.profiles, 1):
        matched.check_space("many", True, False)
        settings = {**BASE, "observability.histograms":mode != "minimal"}
        if mode == "full":
            settings["observability.otlp"] = "127.0.0.1:4318"
            settings["observability.sample_per_mille"] = 1000
        row = matched.trial(dest, f"{i}-{mode}", "many", "B", settings, True, 2, 1536,
                            telemetry=Export(mode))
        with (dest/"results.jsonl").open("a", encoding="utf-8") as out:
            print(json.dumps(row), file=out)
        matched.remove_trial_topic(row, "B")

