"""Local undirected model graph and the execution groups it certifies.

A channel is a technical compatibility label shared by a transfer contract.
Graph identifiers and membership lists stay in the owning model.
"""
from __future__ import annotations

from collections import deque
from itertools import combinations

import p3_types as rt


EXHAUSTIVE_MASK_LIMIT = 5


def compile_graph(graph, member_ids):
    rt.fields(graph, {"nodes", "edges", "anchors", "channels"}, {"grouping"})
    rt.require(graph.get("grouping", "blocks") in ("blocks", "channel"), "GRAPH_GROUPING")
    nodes, edges = graph["nodes"], graph["edges"]
    anchors, channels = graph["anchors"], graph["channels"]
    rt.require(type(nodes) is dict and 2 <= len(nodes) <= 256, "GRAPH_NODES")
    for node, kind in nodes.items():
        rt.ident(node)
        rt.ident(kind)
    rt.require(type(anchors) is list and 2 <= len(anchors) <= 8, "GRAPH_ANCHORS")
    for anchor in anchors:
        rt.ident(anchor)
    rt.require(len(set(anchors)) == len(anchors) and set(anchors) <= nodes.keys()
               and not set(anchors).intersection(member_ids), "GRAPH_ANCHORS")
    rt.require(type(channels) is dict and set(channels) == set(member_ids)
               and channels.keys() <= nodes.keys(), "GRAPH_PORTS")
    for labels in channels.values():
        rt.require(type(labels) is list and len(labels) <= 8, "GRAPH_CHANNELS")
        for label in labels:
            rt.ident(label)
        rt.require(len(set(labels)) == len(labels), "GRAPH_CHANNELS")
    rt.require(type(edges) is list and len(edges) <= 4096, "GRAPH_EDGES")
    neighbours = {node: set() for node in nodes}
    for edge in edges:
        rt.require(type(edge) is list and len(edge) == 2, "GRAPH_EDGE")
        a, b = edge
        rt.ident(a)
        rt.ident(b)
        rt.require(a in nodes and b in nodes and a != b and b not in neighbours[a], "GRAPH_EDGE")
        neighbours[a].add(b)
        neighbours[b].add(a)

    distances = []
    for anchor in anchors:
        distance = {anchor: 0}
        queue = deque([anchor])
        while queue:
            node = queue.popleft()
            for other in neighbours[node]:
                if other not in distance:
                    distance[other] = distance[node] + 1
                    queue.append(other)
        distances.append(distance)

    classes = {}
    for member in member_ids:
        if all(member in distance for distance in distances):
            descriptor = {"type": nodes[member], "distance": [d[member] for d in distances],
                          "degree": len(neighbours[member])}
            classes[member] = ("cls_" + rt.digest(descriptor)[:32], descriptor)
    return classes


def normalized_graph(graph):
    """Canonicalize declaration order without changing the ordered anchor roles."""
    return {**graph, "grouping": graph.get("grouping", "blocks"),
            "edges": sorted(sorted(edge) for edge in graph["edges"]),
            "channels": {node: sorted(labels) for node, labels in graph["channels"].items()}}


def renamed_graph(graph, mapping):
    def name(node):
        return mapping.get(node, node)
    return {**graph, "nodes": {name(n): t for n, t in graph["nodes"].items()},
            "edges": [[name(a), name(b)] for a, b in graph["edges"]],
            "anchors": [name(a) for a in graph["anchors"]],
            "channels": {name(n): labels for n, labels in graph["channels"].items()}}


def local_groups(elements, channels, classes, grouping):
    """Build candidate groups from atomic local contract masks. Count each port once per offer."""
    buckets = {}
    for e in elements:
        member = e["member_id"]
        if member not in classes or not channels[member]:
            continue
        mask = tuple(sorted(channels[member]))
        cls, _ = classes[member]
        buckets.setdefault((cls, e["profile"]), {}).setdefault(mask, []).append(e)

    groups = {}
    for (cls, prof), atoms in buckets.items():
        masks = sorted(atoms)
        labels = sorted({label for mask in masks for label in mask})
        if grouping == "channel":
            for label in labels:
                groups[(cls, prof, label)] = [e for e in elements if label in channels[e["member_id"]]
                                              and e["member_id"] in classes
                                              and classes[e["member_id"]][0] == cls and e["profile"] == prof]
            continue
        if len(masks) <= EXHAUSTIVE_MASK_LIMIT:
            variants = (block for n in range(1, len(masks) + 1) for block in combinations(masks, n))
        else:
            # Above this limit, retain atoms and every local pool sharing a label.
            variants = sorted({(m,) for m in masks} |
                              {tuple(m for m in masks if label in m) for label in labels})
        for block in variants:
            member_ids = {e["member_id"] for m in block for e in atoms[m]}
            groups[(cls, prof, block)] = [e for e in elements if e["member_id"] in member_ids]
    return groups


def contracts_compatible(a, b):
    """A released group may only be paired with a group compatible for every independent choice."""
    def mask_sets(offer):
        if "masks" in offer:
            return offer["masks"]
        return [[offer["channel"]]] if "channel" in offer else None

    left, right = mask_sets(a), mask_sets(b)
    if left is None or right is None:
        return left is None and right is None
    return all(any(label in other for label in mask) for mask in left for other in right)
