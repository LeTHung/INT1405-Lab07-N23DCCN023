"""Lecture 07 lab: client session proxy + three real TCP replica servers.

Replication delay is deterministic logical time, independent of socket transport.
Python 3.10+, standard library only. No shared replica data used by the proxy.
"""
import argparse
import heapq
import json
from pathlib import Path
import socket
import socketserver
import threading

NAMES = ("S1", "S2", "S3")
ZERO = (0, 0, 0)


def vector(values):
    if not isinstance(values, (list, tuple)) or len(values) != 3 or any(type(x) is not int or x < 0 for x in values):
        raise ValueError("Vector needs exactly 3 nonnegative integers")
    return tuple(values)


def dominates(left, right):
    return all(a >= b for a, b in zip(vector(left), vector(right)))


def join(left, right):
    return tuple(max(a, b) for a, b in zip(vector(left), vector(right)))


def relation(left, right):
    left, right = vector(left), vector(right)
    if left == right:
        return "equal"
    if dominates(right, left):
        return "before"
    if dominates(left, right):
        return "after"
    return "concurrent"


class Trace:
    def __init__(self, verbose=True):
        self.lines, self.lock, self.verbose = [], threading.Lock(), verbose

    def log(self, who, message):
        with self.lock:
            line = f"[{who}] {message}"
            self.lines.append(line)
            if self.verbose:
                print(line, flush=True)

    def save(self, path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(self.lines) + "\n", encoding="utf-8")


def rpc(address, request):
    with socket.create_connection(address, timeout=1) as sock:
        sock.settimeout(2)
        sock.sendall((json.dumps(request) + "\n").encode("utf-8"))
        with sock.makefile("rb") as stream:
            data = stream.readline(1024 * 1024 + 1)
    if not data or len(data) > 1024 * 1024 or not data.endswith(b"\n"):
        raise ValueError("Missing or oversized RPC response")
    result = json.loads(data)
    if "error" in result:
        raise RuntimeError(result["error"])
    return result


class Replica:
    def __init__(self, name, trace):
        self.name, self.trace = name, trace
        self.index = NAMES.index(name)
        self.clock = ZERO
        self.applied, self.pending = {}, {}

    def validate_record(self, record):
        origin = record["origin"]
        if origin not in NAMES or type(record["seq"]) is not int or record["seq"] < 1:
            raise ValueError("Invalid write origin/sequence")
        deps, stamp = vector(record["deps"]), vector(record["vector"])
        i = NAMES.index(origin)
        expected = list(deps)
        expected[i] += 1
        if stamp != tuple(expected) or record["seq"] != stamp[i] or record["id"] != f"{origin}:{stamp[i]}":
            raise ValueError("Write timestamp does not match causal dependencies")
        if not isinstance(record["key"], str) or not record["key"]:
            raise ValueError("Write requires a key")
        if not isinstance(record["value"], (str, int, float, bool, type(None))):
            raise ValueError("Value must be a JSON scalar")
        return record

    def drain(self):
        while True:
            ready = next((record for _, record in sorted(self.pending.items()) if dominates(self.clock, record["deps"])), None)
            if ready is None:
                return
            # Each vector component counts a contiguous prefix of applied writes.
            i = NAMES.index(ready["origin"])
            if ready["seq"] != self.clock[i] + 1:
                raise ValueError("Cannot advance a clock with a missing origin write")
            self.applied[ready["id"]] = ready
            del self.pending[ready["id"]]
            self.clock = join(self.clock, ready["vector"])
            self.trace.log(self.name, f"Apply {ready['id']} {ready['key']}={ready['value']!r}; clock={self.clock}")

    def receive(self, record):
        self.validate_record(record)
        prior = self.applied.get(record["id"]) or self.pending.get(record["id"])
        if prior:
            if prior != record:
                raise ValueError("Conflicting payload for an existing write ID")
            return {"clock": self.clock, "duplicate": True}
        self.pending[record["id"]] = record
        self.drain()
        if record["id"] in self.pending:
            self.trace.log(self.name, f"Buffer {record['id']}; dependencies {tuple(record['deps'])} missing")
        return {"clock": self.clock, "buffered": record["id"] in self.pending}

    def write(self, key, value):
        deps = self.clock
        stamp = list(deps)
        stamp[self.index] += 1
        record = {"id": f"{self.name}:{stamp[self.index]}", "origin": self.name,
                  "seq": stamp[self.index], "deps": list(deps), "vector": stamp,
                  "key": key, "value": value}
        self.receive(record)
        return {"record": record, "clock": self.clock}

    def read(self, key, required=ZERO):
        if not dominates(self.clock, required):
            raise ValueError("Replica cannot serve required session history")
        candidates = [r for r in self.applied.values() if r["key"] == key]
        # Deterministic resolution for concurrent overwrites. Causal successors
        # have greater sum(vector); this is NOT a comparison rule for causality.
        chosen = max(candidates, key=lambda r: (sum(r["vector"]), r["origin"], r["seq"]), default=None)
        return {"value": chosen["value"] if chosen else None, "clock": self.clock,
                "write_id": chosen["id"] if chosen else None}

    def handle(self, request):
        kind = request["kind"]
        if kind == "STATUS":
            return {"clock": self.clock, "applied": sorted(self.applied), "pending": sorted(self.pending)}
        if kind == "LOG":
            return {"records": list(self.applied.values())}
        if kind == "APPLY":
            return self.receive(request["record"])
        if kind == "WRITE":
            return self.write(request["key"], request["value"])
        if kind == "READ":
            return self.read(request["key"], vector(request.get("required", ZERO)))
        raise ValueError(f"Unknown request {kind}")


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(3)
        try:
            data = self.rfile.readline(1024 * 1024 + 1)
            if len(data) > 1024 * 1024 or not data.endswith(b"\n"):
                raise ValueError("Invalid RPC frame")
            result = self.server.node.handle(json.loads(data))
        except Exception as exc:
            result = {"error": str(exc)}
        try:
            self.wfile.write((json.dumps(result) + "\n").encode("utf-8"))
        except OSError:
            pass


class Server(socketserver.TCPServer):
    allow_reuse_address = True


class DelayedNetwork:
    """No wall-clock sleeping: delivery is controlled by advance(logical ticks)."""
    def __init__(self, addresses, trace, delay=5):
        if type(delay) is not int or delay < 0:
            raise ValueError("delay must be a nonnegative integer")
        self.addresses, self.trace, self.delay = addresses, trace, delay
        self.now, self.counter, self.queue = 0, 0, []

    def publish(self, origin, record):
        for target in NAMES:
            if target != origin:
                self.counter += 1
                heapq.heappush(self.queue, (self.now + self.delay, self.counter, target, record))
                self.trace.log("NETWORK", f"Delay {record['id']} -> {target} until tick {self.now + self.delay}")

    def advance(self, ticks):
        if type(ticks) is not int or ticks < 0:
            raise ValueError("ticks must be a nonnegative integer")
        self.now += ticks
        while self.queue and self.queue[0][0] <= self.now:
            due, counter, target, record = heapq.heappop(self.queue)
            try:
                rpc(self.addresses[target], {"kind": "APPLY", "record": record})
                self.trace.log("NETWORK", f"Deliver {record['id']} -> {target} at tick {self.now}")
            except (OSError, ValueError, RuntimeError):
                heapq.heappush(self.queue, (self.now + 1, counter, target, record))
                self.trace.log("NETWORK", f"Retry {record['id']} -> {target} next tick")


class SessionUnavailable(RuntimeError):
    pass


class SessionProxy:
    def __init__(self, addresses, network, trace, mode="both", client="CLIENT"):
        if mode not in ("both", "mr", "ryw", "none"):
            raise ValueError("mode must be both, mr, ryw, or none")
        self.addresses, self.network, self.trace = addresses, network, trace
        self.mode, self.client = mode, client
        self.v_read = self.v_write = ZERO

    def read_requirement(self):
        mr = self.v_read if self.mode in ("mr", "both") else ZERO
        ryw = self.v_write if self.mode in ("ryw", "both") else ZERO
        return join(mr, ryw)

    def ensure(self, target, required):
        required = vector(required)
        clock = vector(rpc(self.addresses[target], {"kind": "STATUS"})["clock"])
        if dominates(clock, required):
            return
        self.trace.log("PROXY", f"Validation Failed! {target} clock={clock} does not dominate required={required}; STALL")
        records = {}
        for peer in NAMES:
            if peer == target:
                continue
            try:
                reply = rpc(self.addresses[peer], {"kind": "LOG"})
            except (OSError, ValueError, RuntimeError):
                self.trace.log("PROXY", f"Fetch source {peer} unavailable")
                continue
            for record in reply["records"]:
                index = NAMES.index(record["origin"])
                if clock[index] < record["seq"] <= required[index]:
                    if record["id"] in records and records[record["id"]] != record:
                        raise SessionUnavailable("Conflicting write-set records")
                    records[record["id"]] = record
                    self.trace.log("PROXY", f"Fetch missing write {record['id']} from {peer} -> {target}")
        for record in sorted(records.values(), key=lambda r: (sum(r["vector"]), r["id"])):
            rpc(self.addresses[target], {"kind": "APPLY", "record": record})
        after = vector(rpc(self.addresses[target], {"kind": "STATUS"})["clock"])
        if not dominates(after, required):
            self.trace.log("PROXY", f"BLOCKED: {target} still {after}; required={required}; do not return stale data")
            raise SessionUnavailable("Required write set not reachable; retry when peers recover")
        self.trace.log("PROXY", f"Repair complete: {target} clock={after}; RESUME")

    def write(self, target, key, value):
        # Also carry session dependencies on writes; this strengthens MW/WFR
        # for the modeled, sequential single-session execution.
        self.ensure(target, join(self.v_read, self.v_write))
        response = rpc(self.addresses[target], {"kind": "WRITE", "key": key, "value": value})
        self.v_write = join(self.v_write, response["clock"])
        self.network.publish(target, response["record"])
        self.trace.log(self.client, f"Write {response['record']['id']} via {target}; V_write={self.v_write}")
        return response["record"]

    def read(self, target, key):
        required = self.read_requirement()
        self.ensure(target, required)
        reply = rpc(self.addresses[target], {"kind": "READ", "key": key, "required": required})
        self.v_read = join(self.v_read, reply["clock"])
        self.trace.log(self.client, f"Read via {target}: {key}={reply['value']!r}, clock={tuple(reply['clock'])}; V_read={self.v_read}")
        return reply


class Cluster:
    def __init__(self, trace=None, delay=5, base_port=0):
        self.trace = trace if trace is not None else Trace()
        self.servers, self.threads = {}, {}
        try:
            for index, name in enumerate(NAMES):
                server = Server(("127.0.0.1", base_port + index if base_port else 0), Handler)
                server.node = Replica(name, self.trace)
                self.servers[name] = server
            self.addresses = {name: server.server_address for name, server in self.servers.items()}
            self.network = DelayedNetwork(self.addresses, self.trace, delay)
        except Exception:
            for server in self.servers.values():
                server.server_close()
            raise

    def start(self):
        for name, server in self.servers.items():
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, name=name)
            self.threads[name] = thread
            thread.start()
            self.trace.log(name, f"TCP server listening {server.server_address}; clock={ZERO}")

    def stop_server(self, name):
        self.servers[name].shutdown()
        self.servers[name].server_close()
        self.threads[name].join(2)

    def stop(self):
        for name, thread in self.threads.items():
            if thread.is_alive():
                self.stop_server(name)
        for server in self.servers.values():
            server.server_close()

    def session(self, mode="both", client="CLIENT"):
        return SessionProxy(self.addresses, self.network, self.trace, mode, client)


def demo(trace, mode="both", delay=5):
    cluster = Cluster(trace, delay)
    cluster.start()
    try:
        user = cluster.session(mode)
        user.write("S1", "profile", "Alice")
        raw = rpc(cluster.addresses["S2"], {"kind": "READ", "key": "profile"})
        assert raw["value"] is None
        trace.log("BASELINE", f"S2 before delayed replication: {raw['value']!r}, clock={tuple(raw['clock'])}")
        result = user.read("S2", "profile")
        expected = "Alice" if mode in ("both", "ryw") else None
        assert result["value"] == expected
        trace.log("VERIFY", "PASS RYW preserved" if expected == "Alice" else "EXPECTED RYW violation with RYW disabled")
        # A different session has no writes, so this isolates MR from RYW.
        reader = cluster.session(mode, "READER")
        first = reader.read("S1", "profile")
        second = reader.read("S3", "profile")
        expected = "Alice" if mode in ("both", "mr") else None
        assert first["value"] == "Alice" and second["value"] == expected
        trace.log("VERIFY", "PASS MR preserved across S1 -> S3" if expected == "Alice" else "EXPECTED MR violation with MR disabled")
        cluster.network.advance(delay)
        for target in NAMES:
            assert rpc(cluster.addresses[target], {"kind": "READ", "key": "profile"})["value"] == "Alice"
        trace.log("VERIFY", "PASS eventual propagation converges all 3 replicas")
    finally:
        cluster.stop()


def main():
    parser = argparse.ArgumentParser(description="Session proxy lab: MR + RYW, 3 TCP replicas and delayed replication")
    parser.add_argument("--mode", choices=["both", "mr", "ryw", "none"], default="both")
    parser.add_argument("--delay", type=int, default=5, help="logical ticks, not seconds")
    parser.add_argument("--log", default="examples/trace_guarded.log")
    args = parser.parse_args()
    if args.delay < 0:
        parser.error("delay must be nonnegative")
    trace = Trace()
    try:
        demo(trace, args.mode, args.delay)
    finally:
        trace.save(args.log)


if __name__ == "__main__":
    main()
