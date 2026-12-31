"""Optional Linux TCP counters for matched.py, captured in each client namespace.

Call data.update(net_probe.snapshot(cid)) on each resource boundary for the
Python-enabled Franzfer containers. All values are numeric, suitable for the
flat client_usage snapshot. Use delta(before, after) before interpreting them.

net_rx_unique_bytes counts accepted TCP stream bytes including TLS on port
9094, across the client's Kafka connections (consumer and producer). It is
not Fetch payload or a physical wire count. net_tx_retrans_bytes is outbound
only. DSACKs are namespace-wide, not a byte count. Socket counters are usable
only if their identities match, with no opens or resets during the interval.

Linux UAPI layouts: include/uapi/linux/{inet_diag,tcp}.h in Linux v6.6.
See also net/ipv4/tcp_input.c, tcp_rcv_nxt_update().
"""
import errno
import hashlib
import json
from pathlib import Path
import socket
import struct
import subprocess
import sys


PORT = 9094  # smokec internal TLS endpoint
FIELDS = {
    "net_rx_unique_bytes": ("=Q", 128),   # tcpi_bytes_received
    "net_tx_bytes": ("=Q", 200),          # tcpi_bytes_sent
    "net_tx_retrans_bytes": ("=Q", 208),  # tcpi_bytes_retrans
}
PROC = {
    "Tcp": ("ActiveOpens", "EstabResets", "RetransSegs"),
    "TcpExt": ("TCPDSACKOldSent", "TCPDSACKOfoSent", "TCPRcvQDrop"),
}


def _proc(path):
    lines = Path(path).read_text().splitlines()
    result = {}
    for fields, values in zip(lines[::2], lines[1::2]):
        header, *keys = fields.split()
        name = header.rstrip(":")
        if name in PROC:
            row = dict(zip(keys, values.split()[1:]))
            for key in PROC[name]:
                result["net_" + key] = int(row.get(key, -1))
    return result


def _decode(payload):
    # inet_diag_msg contains a network-order port and an opaque socket cookie.
    if struct.unpack_from("!H", payload, 6)[0] != PORT:
        return None
    cookie = payload[44:52]
    offset = 72
    while offset + 4 <= len(payload):
        length, kind = struct.unpack_from("=HH", payload, offset)
        if length < 4 or offset + length > len(payload):
            raise ValueError("invalid INET_DIAG attribute")
        if kind == 2:  # INET_DIAG_INFO
            info = payload[offset + 4:offset + length]
            return cookie, {key: struct.unpack_from(fmt, info, pos)[0]
                            for key, (fmt, pos) in FIELDS.items()}
        offset += (length + 3) & ~3
    raise ValueError("missing TCP_INFO")


def _sockets(family):
    # Read-only SOCK_DIAG_BY_FAMILY query for TCP_ESTABLISHED in this netns.
    body = struct.pack("=BBBBI48x", family, socket.IPPROTO_TCP, 2, 0, 1 << 1)
    header = struct.Struct("=IHHII")
    request = header.pack(header.size + len(body), 20, 0x301, 1, 0) + body
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, 4) as sock:
        sock.settimeout(2)
        sock.sendto(request, (0, 0))
        while True:
            buf, _, flags, sender = sock.recvmsg(65536)
            if sender[0] != 0 or flags & socket.MSG_TRUNC:
                raise ValueError("incomplete INET_DIAG reply")
            pos = 0
            while pos < len(buf):
                length, kind, flags, seq, _ = header.unpack_from(buf, pos)
                if seq != 1 or length < header.size or pos + length > len(buf) or flags & 0x10:
                    raise ValueError("interrupted INET_DIAG dump")
                payload = buf[pos + header.size:pos + length]
                pos += (length + 3) & ~3
                if kind in (2, 3):  # NLMSG_ERROR or NLMSG_DONE
                    code = struct.unpack_from("=i", payload)[0]
                    if code:
                        raise OSError(-code, "INET_DIAG")
                    if kind == 3:
                        return
                elif kind == 20:
                    item = _decode(payload)
                    if item is not None:
                        yield item


def local():
    result = {**_proc("/proc/net/snmp"), **_proc("/proc/net/netstat")}
    try:
        items = list(_sockets(socket.AF_INET))
        try:
            items.extend(_sockets(socket.AF_INET6))
        except OSError as err:
            if err.errno != errno.EAFNOSUPPORT:
                raise
        # Compare identities without exporting addresses or socket cookies.
        ids = sorted(cookie for cookie, _ in items)
        result["net_socket_set"] = int.from_bytes(hashlib.sha256(b"".join(ids)).digest()[:6], "big")
        result["net_sockets"] = len(items)
        for key in FIELDS:
            result[key] = sum(values[key] for _, values in items)
    except (OSError, ValueError, struct.error):
        # An image or kernel can deny socket diagnostics. Preserve /proc
        # observations and explicitly mark the TCP_INFO fields unavailable.
        result.update(dict.fromkeys((*FIELDS, "net_socket_set", "net_sockets"), -1))
    return result


def snapshot(cid):
    """Run the same module from stdin. No host paths or extra mounts required."""
    data = subprocess.check_output(
        ["docker", "exec", "-i", cid, "python3", "-B", "-"],
        input=Path(__file__).read_bytes(), timeout=12)
    return json.loads(data)


def delta(before, after):
    """Only return TCP byte deltas when they refer to a stable socket set."""
    values = {k: after[k] - v for k, v in before.items()
              if k.startswith("net_") and 0 <= v <= after.get(k, -1)}
    stable = (before.get("net_sockets", 0) > 0
              and all(values.get("net_" + k) == 0
                      for k in ("sockets", "socket_set", "ActiveOpens", "EstabResets"))
              and FIELDS.keys() <= values.keys())
    values.pop("net_socket_set", None)
    values.pop("net_sockets", None)
    if not stable:
        for k in FIELDS:
            values.pop(k, None)
    values["net_stable"] = stable
    return values


if __name__ == "__main__":
    print(json.dumps(snapshot(sys.argv[1]) if len(sys.argv) > 1 else local()))
