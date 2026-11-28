"""Four local HTTP stages, a client and the checkpoint representation."""

import copy
import json
from collections import Counter
from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

STAGES = ("normalize", "context", "prepare", "origin")


def serve_stage(transform):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/run":
                self.send_error(404)
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
                if not 0 < length <= 65536:
                    raise ValueError("Invalid request length")
                body = json.loads(self.rfile.read(length))
                result = transform(body)
                encoded = json.dumps(result).encode()
            except (ValueError, TypeError, KeyError) as exc:
                self.send_error(400, str(exc))
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, *args):
            pass

    return HTTPServer(("127.0.0.1", 0), Handler)


@contextmanager
def local_workflow(target):
    def normalize(frame):
        return {"request": dict(frame["request"]), "context": frame["context"]}

    def attach_context(frame):
        return {**frame, "prepared_for": frame["context"]}

    def prepare(frame):
        return {**frame, "payload": dict(frame["request"])}

    def origin(frame):
        if frame["prepared_for"] != frame["context"] or frame["payload"] != frame["request"]:
            raise ValueError("Inconsistent prepared state")
        return {"result": target(frame["payload"])}

    ports = {}
    with ExitStack() as stack:
        for name, transform in zip(STAGES, (normalize, attach_context, prepare, origin)):
            server = serve_stage(transform)
            stack.callback(server.server_close)
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
            thread.start()
            stack.callback(thread.join)
            stack.callback(server.shutdown)
            ports[name] = server.server_port
        yield Workflow(ports)


class Workflow:
    def __init__(self, ports):
        self.ports = ports
        self.calls = Counter()

    def call(self, stage, frame):
        client = HTTPConnection("127.0.0.1", self.ports[stage], timeout=5)
        try:
            client.request("POST", "/run", json.dumps(frame), {"Content-Type": "application/json"})
            response = client.getresponse()
            body = response.read()
            if response.status != 200:
                raise RuntimeError(f"{stage} returned HTTP {response.status}")
            self.calls[stage] += 1
            return json.loads(body)
        finally:
            client.close()

    def prepare(self, execution, request, context):
        frame = {"request": dict(request), "context": context}
        points = []
        for index, name in enumerate(STAGES[:-1], start=1):
            frame = self.call(name, frame)
            points.append({"source": execution, "stage": index, "context": context,
                           "editable": list(request), "frame": frame})
        return frame, points

    def evaluate(self, frame):
        return self.call("origin", frame)["result"]

    def resume(self, checkpoint, patch):
        if not patch.keys() <= set(checkpoint["editable"]):
            raise ValueError("Checkpoint does not permit all requested substitutions")
        frame = copy.deepcopy(checkpoint["frame"])
        frame["request"].update(patch)
        if "payload" in frame:
            frame["payload"].update(patch)
        for stage in STAGES[checkpoint["stage"]:-1]:
            frame = self.call(stage, frame)
        return frame, self.evaluate(frame)


def checkpoint_for(points, source, context, fields):
    for point in sorted(points, key=lambda p: p["stage"], reverse=True):
        if (point["source"] == source and point["context"] == context
                and point["frame"]["context"] == context and 1 <= point["stage"] <= 3
                and fields <= set(point["editable"])):
            return point
    return None
