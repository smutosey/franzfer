"""Validate a synthetic handoff and dashboard queries against five /metrics snapshots."""
import argparse
import base64
import http.server
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request

PROM = "prom/prometheus:v3.5.0"
GRAFANA = "grafana/grafana:12.1.1"


def graph_labels(edge):
    # The dashboard keeps edge IDs stable and places the short instance name
    # before the route. Grafana truncates long node labels in the canvas.
    result = {"id": edge["id"]}
    for field in ("source", "target"):
        endpoint = edge[field]
        if endpoint.count("/") == 4:
            cluster, route, role, principal, node = endpoint.split("/")
            endpoint = f"{node} · {principal} @ {cluster}/{route}/{role}"
        result[field] = endpoint
    return result


def subscription(route, recipient):
    return dict(cluster="lab", route=route, sender="gateway", recipient=recipient,
                topic=f"franzfer.v1.data.{route}", group=f"franzfer.v1.{route}.{recipient}")


def serve():
    metrics = json.loads(Path("/test/metrics.json").read_text())
    assert len(metrics) == 5

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = metrics[self.server.server_port - 9090].encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.end_headers()
            self.wfile.write(body)

    for port in range(9090, 9095):
        server = http.server.HTTPServer(("127.0.0.1", port), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Event().wait()


def check():
    def api(path, data=None, prom=False):
        port = 9099 if prom else 3000
        request = urllib.request.Request(f"http://127.0.0.1:{port}/api/{path}")
        if not prom:
            secret = Path("/test/password").read_bytes()
            token = base64.b64encode(b"admin:" + secret).decode()
            request.add_header("Authorization", "Basic " + token)
        if data:
            request.add_header("Content-Type", "application/json")
            request.data = json.dumps(data).encode()
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.load(response)

    def query(expr):
        result = api("v1/query?" + urllib.parse.urlencode({"query": expr}), prom=True)
        assert result["status"] == "success", result
        return result["data"]["result"]

    for i in range(90):
        try:
            if len(query('up{job="franzfer"} == 1')) == 5 and api("health")["database"] == "ok":
                break
        except OSError:
            pass
        time.sleep(1)
    else:
        raise TimeoutError("monitor stack did not start or could not scrape all endpoints")
    time.sleep(3)
    source = {"name":"lab", "type":"prometheus", "url":"http://127.0.0.1:9099",
              "access":"proxy", "uid":"lab"}
    api("datasources", source)
    dashboard = json.loads(Path("/test/panel.json").read_text().replace("${DS_PROMETHEUS}", "lab"))
    dashboard.pop("__inputs", None)
    uid = api("dashboards/db", {"dashboard": dashboard})["uid"]
    saved = api("dashboards/uid/" + uid)["dashboard"]
    assert len(saved["panels"]) == len(dashboard["panels"])
    results = {p["id"]: [query(t["expr"]) for t in p["targets"]] for p in saved["panels"]}
    panels = {pid: list(map(len, rows)) for pid, rows in results.items()}

    def identities(rows, keys):
        # Prometheus can omit the empty group label on a publisher without receipts.
        return {tuple(row["metric"].get(key, "") if key == "group" else row["metric"][key]
                      for key in keys) for row in rows}

    edges = query("franzfer_edge_info and on(job,instance) (franzfer_ready == 1)")
    links = ("id", "source", "target")
    assert edges and identities(results[1][0], links) == identities(
        [{"metric": graph_labels(r["metric"])} for r in edges], links)
    routes = query("franzfer_route_info")
    fields = ("job", "instance", "cluster", "route", "role", "node")
    with_group = fields + ("group",)
    subscribed = [r for r in routes if r["metric"].get("group")]
    senders = [r for r in subscribed if r["metric"]["role"] == "producer"]
    assert identities(results[3][0], with_group) == identities(routes, with_group)
    assert identities(results[5][0], with_group) == identities(subscribed, with_group)
    assert identities(results[9][0], fields) == identities(routes, fields)
    if query("franzfer_spool_sample_timestamp_seconds"):
        assert identities(results[9][1], fields) == identities(routes, fields)
    assert identities(results[16][0], fields) == identities(senders, fields)

    # sidecar.py::manifest randomizes the two route names. Only derive those
    # names and the scrape addresses from the snapshots, never the recipients.
    by_node = {r["metric"]["node"]: r["metric"] for r in routes}
    assert len(routes) == len(by_node) == 5
    assert by_node["send"]["route"] != by_node["submit"]["route"]
    advertised = query("franzfer_expected_subscription_info == 1")
    ready = query('franzfer_route_info{role="consumer"} and on(job,instance) (franzfer_ready == 1)')
    assert len(advertised) == len(ready) == 3
    for sender, receiver, recipient in (("send", "recv", "archive"), ("send", "crypto", "crypto"),
                                        ("submit", "reports", "archive")):
        assert by_node[sender]["role"] == "producer"
        expected = subscription(by_node[sender]["route"], recipient)
        for rows, node in ((advertised, sender), (ready, receiver)):
            labels = expected | {key: by_node[node][key] for key in ("job", "instance")}
            assert tuple(labels.values()) in identities(rows, labels), (node, labels)
    omitted = query("franzfer_subscriptions_omitted == 0")
    assert identities(omitted, ("instance",)) == {(by_node[n]["instance"],) for n in ("send", "submit")}
    assert results[2][0] == [], results[2][0]
    rules = api("v1/rules", prom=True)["data"]["groups"][0]["rules"]
    assert rules and all(r["health"] == "ok" for r in rules), rules
    print(json.dumps(dict(grafana=GRAFANA, prometheus=PROM, uid=uid, series_by_panel=panels,
                          rules={r["name"]: r["health"] for r in rules}, up=5,
                          verified_subscriptions=len(advertised))))


def handoff(dashboard):
    """Build promtool cases from the exact panel targets, including real label joins."""
    targets = {p["id"]: p["targets"] for p in dashboard["panels"]}
    series, checks = [], []

    def selector(labels):
        return "{" + ",".join(f'{k}="{v}"' for k,v in sorted(labels.items())) + "}"

    def series_for(metric, labels, values):
        series.append(dict(series=metric+selector(labels), values=values))

    def expect(panel, minute, rows, predicate="", target=0):
        query = targets[panel][target]["expr"]
        checks.append(dict(expr=f"({query}){predicate}", eval_time=f"{minute}m",
                           exp_samples=[dict(labels=labels, value=n) for labels,n in rows]))

    def endpoint(instance):
        return dict(job="franzfer", instance=instance)

    def edge(instance, node, route, recipient, ready="1x5", present="1x5", files="0x5"):
        bus = f"lab/franzfer.v1.data.{route}"
        labels = dict(**endpoint(instance), **subscription(route, recipient),
                      node=node, role="consumer", backend="sqlite", mode="kafka_only")
        source, target = bus, f"lab/{route}/consumer/{recipient}/{node}"
        if not recipient:
            group = f"franzfer.v1.receipts.{route}.gateway" if route == "p" else ""
            labels.update(role="producer", group=group)
            source, target = f"lab/{route}/producer/gateway/{node}", bus
        link = dict(source=source, target=target, id=source+"->"+target)
        if ready:
            series_for("franzfer_ready", endpoint(instance), ready)
        series_for("franzfer_route_info", labels, present)
        series_for("franzfer_edge_info", labels | link, present)
        series_for("franzfer_edge_files_total", labels | link, files)
        return selector(graph_labels(link))

    for route, recipients in (("p", ("archive","crypto")), ("q", ("archive",))):
        for recipient in recipients:
            labels = endpoint("send-"+route) | subscription(route,recipient)
            series_for("franzfer_expected_subscription_info", labels, "1x5")
    persistent = [edge("send-p", "src", "p", ""), edge("send-q", "src", "q", ""),
                  edge("crypto", "crypto", "p", "crypto"), edge("other", "other", "q", "archive")]
    # Same scrape address, new process identity at minute 3. Historical counter
    # samples must not keep the old graph edge alive through the range selector.
    old = edge("one", "old", "p", "archive", "1 1 0 1 0 0", "1 1 1 stale", "0 2 2 stale")
    new = edge("one", "new", "p", "archive", None, "_ _ _ 1 1 1", "_ _ _ 0 0 0")
    peer = edge("two", "peer", "p", "archive", "0 0 0 0 1 1")
    series_for("franzfer_consumer_lag_records", endpoint("one"), "0 2 NaN 7 0 0")
    series_for("franzfer_consumer_lag_records", endpoint("two"), "0 0 0 0 3 0")

    # Both senders must appear in the graph. Only p consumes receipt records.
    series_for("franzfer_consumer_lag_records", endpoint("send-p"), "0 stale")
    series_for("franzfer_consumer_lag_records", endpoint("send-q"), "NaN stale")
    sender = dict(**endpoint("send-p"), cluster="lab", route="p", role="producer", node="src")
    series_for("franzfer_disk_headroom_bytes", endpoint("send-p"), "8192x5")
    series_for("franzfer_spool_headroom_bytes", endpoint("send-p"), "NaN 0 4096 NaN NaN NaN")
    expect(9, 1, [(selector(sender), 8192)])
    expect(9, 1, [(selector(sender), 0)], target=1)
    expect(9, 2, [(selector(sender), 4096)], target=1)
    expect(9, 3, [], " == 0", target=1)
    expect(5, 0, [(selector(sender | {"group": "franzfer.v1.receipts.p.gateway"}), 0)],
           ' and on(instance) franzfer_ready{instance=~"send-.+"}')
    for instance in ("send-p", "send-q", "crypto"):
        series_for("franzfer_receipt_records_total", endpoint(instance), "0x5")
    expect(16, 5, [(selector(sender), 0)])

    for minute, active in ((0,old), (2,None), (3,new), (4,peer)):
        expect(1, minute, [(e, 0) for e in persistent + ([active] if active else [])])
    expect(1, 1, [(e, 0) for e in persistent] + [(old,2)])
    missing = endpoint("send-p") | subscription("p", "archive")
    expect(2, 2, [("franzfer_expected_subscription_info"+selector(missing), 1)])
    for minute in (0, 3, 4):
        expect(2, minute, [])
    for minute, instance, node, lag in ((1,"one","old",2), (3,"one","new",7), (4,"two","peer",3)):
        labels = dict(**endpoint(instance), **subscription("p","archive"), node=node,
                      role="consumer", backend="sqlite", mode="kafka_only")
        expect(3, minute, [(selector(labels),1)], ' == 1 and on(job,instance) franzfer_ready{instance="'+instance+'"}')
        series_labels = selector({k:v for k,v in labels.items()
                                  if k in ("job","instance","cluster","route","node","role","group")})
        expect(5, minute, [(series_labels, lag)], " > 0")
        if node == "peer":
            expect(5, 5, [(series_labels, 0)], " and on(job,instance) (franzfer_ready == 1)")
    expect(5, 2, [], ' == 0 and on(instance) franzfer_ready{instance="one"}')
    return dict(evaluation_interval="1m", tests=[dict(name="Franzfer route handoff",
                interval="1m", input_series=series, promql_expr_test=checks)])


def run(args, work):
    def docker(*cmd):
        return subprocess.check_output(["docker", *cmd], text=True, timeout=120).strip()

    root = Path(__file__).resolve().parents[2] / "deploy/monitoring"
    (work / "metrics.json").write_bytes(args.metrics.read_bytes())
    (work / "panel.json").write_bytes((root / "franzfer.json").read_bytes())
    (work / "rules.yml").write_bytes((root / "franzfer.rules.yml").read_bytes())
    (work / "qa.py").write_bytes(Path(__file__).read_bytes())
    (work / "password").write_text(secrets.token_hex(24))
    (work / "prom.yml").write_text("""global:
  scrape_interval: 1s
  evaluation_interval: 1s
rule_files: [/test/rules.yml]
scrape_configs:
- job_name: franzfer
  static_configs:
  - targets: ['127.0.0.1:9090','127.0.0.1:9091','127.0.0.1:9092','127.0.0.1:9093','127.0.0.1:9094']
""")
    common = ["-v", f"{work}:/test:ro", "--security-opt=no-new-privileges"]
    print(docker("run","--rm","--network","none",*common,"--entrypoint","/bin/promtool",
                 PROM,"check","rules","/test/rules.yml"))
    tests = handoff(json.loads((work / "panel.json").read_text(encoding="utf-8")))
    (work / "handoff.yml").write_text(json.dumps(tests), encoding="utf-8")
    print(docker("run","--rm","--network","none",*common,"--entrypoint","/bin/promtool",
                 PROM,"test","rules","/test/handoff.yml"))
    containers = []
    port_args = ["--network", "none"]
    viewer = []
    if args.snapshot:
        port_args = ["-p", "127.0.0.1::3000"]
        viewer = ["-e", "GF_AUTH_ANONYMOUS_ENABLED=true", "-e", "GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer",
                  "-e", "GF_ANALYTICS_CHECK_FOR_UPDATES=false", "-e", "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false"]

    try:
        containers.append(docker("run","-d",*common,*port_args,"python:3.13-slim-bookworm",
                                 "python3","-B","/test/qa.py","serve"))
        common += ["--network", "container:" + containers[0]]
        containers.append(docker("run","-d",*common,"--tmpfs","/prometheus:mode=1777",PROM,
                                 "--config.file=/test/prom.yml","--web.listen-address=127.0.0.1:9099",
                                 "--storage.tsdb.path=/prometheus"))
        containers.append(docker("run","-d",*common,"--tmpfs","/var/lib/grafana:mode=1777",
                                 "-e","GF_SECURITY_ADMIN_PASSWORD__FILE=/test/password",
                                 "-e","GF_ANALYTICS_REPORTING_ENABLED=false",
                                 "-e","GF_PLUGINS_PREINSTALL_DISABLED=true",*viewer,GRAFANA))
        result = docker("exec",containers[0],"python3","-B","/test/qa.py","check")
        report = json.loads(result)
        report["synthetic_handoff_checks"] = len(tests["tests"][0]["promql_expr_test"])
        args.output.write_text(json.dumps(report, indent=2)+"\n")
        print(result)
        if args.snapshot:
            host = docker("port", containers[0], "3000/tcp")
            assert host.startswith("127.0.0.1:")
            url = f"http://{host}/d-solo/{report['uid']}/franzfer?orgId=1&panelId=1&theme=dark"
            from playwright.sync_api import sync_playwright
            with sync_playwright() as pw:
                browser = pw.chromium.launch(executable_path=args.browser)
                page = browser.new_page(viewport={"width": 1420, "height": 740})
                page.goto(url)
                page.get_by_text("Ready paths", exact=False).first.wait_for()
                page.locator("svg circle").nth(6).wait_for(state="attached", timeout=15000)
                page.get_by_text("Computing layout", exact=False).wait_for(state="hidden")
                page.screenshot(path=args.snapshot, animations="disabled")
                browser.close()
    finally:
        for cid in reversed(containers):
            subprocess.run(["docker", "rm", "-f", cid], check=False)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("verification requires assertions")
    if sys.argv[1:] == ["--handoff"]:
        dashboard = Path(__file__).resolve().parents[2] / "deploy/monitoring/franzfer.json"
        print(json.dumps(handoff(json.loads(dashboard.read_text(encoding="utf-8"))), indent=2))
    elif sys.argv[1:] == ["serve"]:
        serve()
    elif sys.argv[1:] == ["check"]:
        check()
    else:
        parser = argparse.ArgumentParser()
        parser.add_argument("--metrics", type=Path, required=True)
        parser.add_argument("--output", type=Path, required=True)
        parser.add_argument("--snapshot", type=Path, help="Render the synthetic route graph on loopback")
        parser.add_argument("--browser", help="Chromium-compatible executable for Playwright")
        with tempfile.TemporaryDirectory() as tmp:
            run(parser.parse_args(), Path(tmp))
