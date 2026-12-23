#!/usr/bin/env python3
"""Generate transport_channel.csv for topologies with multi-port DEVICE nodes."""

from __future__ import annotations

import argparse
import csv
from collections import Counter, defaultdict
from pathlib import Path

from run_ns3ub import read_traffic

CHANNEL_COLUMNS = ("nodeId1", "portId1", "tpn1", "nodeId2", "portId2", "tpn2", "priority", "metric")


def parse_node_range(value: str) -> range:
    first, separator, last = value.partition("..")
    start = int(first)
    return range(start, int(last) + 1) if separator else range(start, start + 1)


def read_device_ports(topology: Path) -> tuple[dict[int, list[int]], dict[int, set[int]]]:
    expected_ports: dict[int, int] = {}
    with (topology / "node.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            if row["nodeType"] != "DEVICE":
                continue
            port_num = int(row["portNum"])
            if port_num <= 0:
                raise ValueError(f"Invalid DEVICE portNum {port_num} in {topology / 'node.csv'}")
            for node in parse_node_range(row["nodeId"]):
                if node in expected_ports:
                    raise ValueError(f"Duplicate DEVICE node {node} in {topology / 'node.csv'}")
                expected_ports[node] = port_num

    device_ports: dict[int, list[int]] = defaultdict(list)
    leaves: dict[int, set[int]] = defaultdict(set)
    with (topology / "topology.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            first, second = int(row["nodeId1"]), int(row["nodeId2"])
            if first in expected_ports and second not in expected_ports:
                device, switch, port = first, second, int(row["portId1"])
            elif second in expected_ports and first not in expected_ports:
                device, switch, port = second, first, int(row["portId2"])
            else:
                continue
            device_ports[device].append(port)
            leaves[device].add(switch)

    ports_by_node: dict[int, list[int]] = {}
    for node, port_num in expected_ports.items():
        ports = sorted(device_ports.get(node, []))
        if len(set(ports)) != len(ports):
            raise ValueError(f"DEVICE {node} has duplicate access port IDs")
        if len(ports) != port_num:
            raise ValueError(
                f"DEVICE {node} declares portNum={port_num} but has {len(ports)} access links"
            )
        ports_by_node[node] = ports
    return ports_by_node, leaves


def tp_channels(tasks, device_ports: dict[int, list[int]], leaves: dict[int, set[int]]):
    pairs = {
        (*sorted((task.source, task.destination)), task.priority)
        for task in tasks.values()
        if task.operation == "URMA_WRITE"
    }
    next_tpn: Counter[int] = Counter()
    for left, right, priority in sorted(pairs):
        if left not in device_ports or right not in device_ports:
            raise ValueError(f"Task pair ({left}, {right}) references a non-DEVICE node")
        if left == right:
            raise ValueError(f"Task pair ({left}, {right}) must use distinct DEVICE nodes")
        left_tpn, right_tpn = next_tpn[left], next_tpn[right]
        left_port = device_ports[left][left_tpn % len(device_ports[left])]
        right_port = device_ports[right][right_tpn % len(device_ports[right])]
        metric = 2 if leaves[left] & leaves[right] else 4
        yield left, left_port, left_tpn, right, right_port, right_tpn, priority, metric
        next_tpn.update((left, right))


def generate(topology: Path, traffic: Path, output: Path) -> None:
    device_ports, leaves = read_device_ports(topology)
    tasks = read_traffic(traffic.read_bytes())
    rows = list(tp_channels(tasks, device_ports, leaves))
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(CHANNEL_COLUMNS)
        writer.writerows(rows)
    print(f"{len(rows)} TP entries from {len(device_ports)} DEVICE nodes -> {output}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topology", type=Path, help="shared topology directory with node.csv and topology.csv")
    parser.add_argument("traffic", type=Path, help="traffic.csv path")
    parser.add_argument("-o", "--output", type=Path,
                        help="output path (default: transport_channel.csv next to traffic.csv)")
    args = parser.parse_args()
    output = args.output or args.traffic.with_name("transport_channel.csv")
    try:
        generate(args.topology, args.traffic, output)
    except (OSError, ValueError) as error:
        parser.exit(2, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    main()
