#!/usr/bin/env python3
"""Run an NS-3-UB case from its native configuration directory."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from graphlib import CycleError, TopologicalSorter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NETWORK_FILES = ("node.csv", "topology.csv", "routing_table.csv", "transport_channel.csv")
REQUIRED_FILES = (*NETWORK_FILES, "traffic.csv", "network_attribute.txt")
TRAFFIC_COLUMNS = (
    "taskId", "sourceNode", "destNode", "dataSize(Byte)", "opType",
    "priority", "delay", "phaseId", "dependOnPhases",
)
FLOW_COLUMNS = (
    "task_id", "source", "destination", "data_size", "start_time", "completion_time",
    "flow_completion_time", "priority",
)
MAX_URMA_TRANSFER_BYTES = (1 << 24) * 4096  # TP packet sequence space × native MTU.


@dataclass(frozen=True)
class TrafficTask:
    task_id: int
    source: int
    destination: int
    data_size: int
    operation: str
    priority: int


def read_traffic(data: bytes) -> dict[int, TrafficTask]:
    """Read metadata using the simulator's positional CSV layouts."""
    tasks = {}
    phases = defaultdict(set)
    with io.StringIO(data.decode("utf-8-sig"), newline=None) as stream:
        header = next(stream, "").strip().split(",")
        if len(header) not in (9, 10):
            raise ValueError("traffic.csv requires 9 columns, or 10 with the address in column 5")
        has_address = len(header) == 10
        for line_number, line in enumerate(stream, 2):
            if not line.strip() or line.startswith("#"):
                continue
            fields = [field.strip() for field in line.rstrip("\r\n").split(",")]
            if len(fields) == len(header) - 1:
                fields.append("")  # A blank final dependency column may omit its comma.
            try:
                if len(fields) != len(header):
                    raise ValueError("wrong number of columns")
                if has_address:
                    address = fields.pop(4)
                    if address and not 0 <= int(address, 16) <= 2**64 - 1:
                        raise ValueError("address is outside the unsigned 64-bit range")
                task_id, source, destination, size = map(int, fields[:4])
                operation = fields[4]
                priority = int(fields[5])
                phase = int(fields[7])
                dependencies = {int(value) for value in fields[8].split()}
                numbers = (task_id, source, destination, priority, phase, *dependencies)
                if min(numbers) < 0 or max(numbers) > 2**31 - 1:
                    raise ValueError("integer fields must be within the native signed 32-bit range")
                if operation not in {"URMA_WRITE", "MEM_LOAD", "MEM_STORE"}:
                    raise ValueError(f"unsupported operation {operation!r}")
                if size <= 0:
                    raise ValueError("dataSize(Byte) must be positive")
                if operation == "URMA_WRITE" and size > MAX_URMA_TRANSFER_BYTES:
                    raise ValueError("URMA_WRITE exceeds the 24-bit TP packet sequence space")
                if operation != "URMA_WRITE" and (size > 2**31 - 1 or task_id > 2**16 - 1):
                    raise ValueError("MEM task size or task ID exceeds the supported range")
                if task_id in tasks:
                    raise ValueError(f"duplicate task ID {task_id}")
            except ValueError as error:
                raise ValueError(f"traffic.csv line {line_number}: {error}") from error
            tasks[task_id] = TrafficTask(task_id, source, destination, size, operation, priority)
            phases[phase].update(dependencies)

    unknown = set().union(*phases.values()) - phases.keys()
    if unknown:
        raise ValueError(f"traffic.csv references missing phases: {sorted(unknown)}")
    try:
        tuple(TopologicalSorter(phases).static_order())
    except CycleError as error:
        raise ValueError(f"traffic.csv has cyclic phase dependencies: {error.args[1]}") from error
    return tasks


def find_binary() -> Path:
    override = os.environ.get("UBSIM_NS3_BINARY")
    if override:
        binary = Path(override).expanduser().resolve()
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise ValueError(f"UBSIM_NS3_BINARY is not an executable file: {binary}")
        return binary

    binary = ROOT / "build/ns3ub-v2.1/ub-ubsim-host"
    if binary.is_file() and os.access(binary, os.X_OK):
        return binary.resolve()
    raise ValueError("Build sims/ns3ub_adapter or set UBSIM_NS3_BINARY to ub-ubsim-host")


def runtime_environment(binary: Path) -> tuple[Path, dict[str, str]]:
    # Standard NS-3 build: <checkout>/<build>/scratch/<binary>.
    working_dir = next((parent for parent in binary.parents if (parent / "ns3").is_file()),
                       ROOT / "sims/ns-3-ub")
    if not (working_dir / "ns3").is_file():
        working_dir = ROOT
    env = os.environ.copy()
    library_dirs = [binary.parent.parent / "lib", binary.parent / "lib", binary.parent, ROOT / "bin"]
    for name in ("LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH") if sys.platform == "darwin" else ("LD_LIBRARY_PATH",):
        paths = [str(path) for path in library_dirs if path.is_dir()]
        if env.get(name):
            paths.append(env[name])
        env[name] = os.pathsep.join(paths)
    return working_dir, env


def read_flow_events(path: Path, tasks: dict[int, TrafficTask]):
    starts, completes = {}, {}
    simulation_time = None
    if not path.is_file():
        return starts, completes, simulation_time, None
    try:
        with path.open(newline="") as stream:
            events = csv.DictReader(stream)
            if events.fieldnames != ["event", "task_id", "time_ps"]:
                raise ValueError("Unexpected NS-3-UB flow event header")
            for row in events:
                name = row["event"]
                time = int(row["time_ps"] or "")
                if simulation_time is not None or time < 0:
                    raise ValueError("Invalid timestamp or event after simulation_end")
                if name == "simulation_end":
                    simulation_time = time
                    continue
                task_id = int(row["task_id"] or "")
                times = {"start": starts, "complete": completes}.get(name)
                if times is None or task_id not in tasks or task_id in times:
                    raise ValueError(f"Unexpected or duplicate {name} event for task {task_id}")
                if name == "complete" and (task_id not in starts or time < starts[task_id]):
                    raise ValueError(f"Completion before start for task {task_id}")
                times[task_id] = time
        latest_event = max(max(starts.values(), default=0), max(completes.values(), default=0))
        if simulation_time is not None and latest_event > simulation_time:
            raise ValueError("Flow event timestamp exceeds simulation_end")
    except (OSError, ValueError) as error:
        return starts, completes, None, str(error)
    return starts, completes, simulation_time, None


def ns(picoseconds: int | float | None) -> float | None:
    return None if picoseconds is None else picoseconds / 1000


def write_results(run_dir: Path, benchmark: str, tasks: dict[int, TrafficTask],
                  traffic_hash: str, exit_code: int, error: str | None) -> int:
    starts, completes, simulation_time, trace_error = read_flow_events(
        run_dir / "trace/flow_events.csv", tasks,
    )
    error = error or trace_error
    flow_times = {task_id: end - starts[task_id] for task_id, end in completes.items()}
    with (run_dir / "flow_results.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(FLOW_COLUMNS)
        for task in tasks.values():
            task_id = task.task_id
            writer.writerow((
                task_id, task.source, task.destination, task.data_size, ns(starts.get(task_id)),
                ns(completes.get(task_id)), ns(flow_times.get(task_id)), task.priority,
            ))

    complete = simulation_time is not None and len(completes) == len(tasks)
    critical = max(completes, key=lambda task_id: (completes[task_id], -task_id)) if complete else None
    if exit_code == 0 and (not complete or error):
        exit_code = 1
        error = error or "Simulation ended without complete flow statistics"
    summary = {
        "benchmark": benchmark,
        "simulation_status": "success" if exit_code == 0 else "failed",
        "exit_code": exit_code,
        "total_flows": len(tasks),
        "completed_flows": len(completes),
        "simulation_time_ns": ns(simulation_time),
        "makespan_ns": ns(completes.get(critical)),
        "critical_flow_id": critical,
        "average_flow_completion_time_ns": ns(sum(flow_times.values()) / len(flow_times)) if complete else None,
        "max_flow_completion_time_ns": ns(max(flow_times.values())) if complete else None,
        "traffic_sha256": traffic_hash,
        **({"error": error} if error else {}),
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return exit_code


def run(benchmark: Path, timeout: float | None, mtp_threads: int = 0) -> int:
    missing = [name for name in REQUIRED_FILES if not (benchmark / name).is_file()]
    if missing:
        raise ValueError(f"{benchmark}: missing {', '.join(missing)}")
    traffic = (benchmark / "traffic.csv").read_bytes()
    tasks = read_traffic(traffic)
    if not tasks:
        raise ValueError(f"{benchmark}: traffic.csv has no tasks. Supply the original workload.")
    traffic_hash = hashlib.sha256(traffic).hexdigest()
    lock = benchmark / "traffic.sha256"
    if lock.is_file() and lock.read_text().split()[:1] != [traffic_hash]:
        raise ValueError(f"{benchmark}: traffic.csv differs from traffic.sha256")
    binary = find_binary()

    fault = benchmark / "fault.csv"
    attributes = (benchmark / "network_attribute.txt").read_bytes()
    fault_values = re.findall(rb'^\s*global\s+UB_FAULT_ENABLE\s+"([^"]+)"', attributes, re.M)
    if fault_values and fault_values[-1].lower() in {b"true", b"1"} and not fault.is_file():
        raise ValueError(f"{benchmark}: UB_FAULT_ENABLE requires fault.csv")

    runs = benchmark / "runs"
    runs.mkdir(exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S_")
    run_dir = Path(tempfile.mkdtemp(prefix=stamp, dir=runs))
    trace = run_dir / "trace"
    trace.mkdir()
    # v2.1 standalone LD/ST has no physical address column. Retain the
    # original input and its hash for imported legacy cases.
    if len(traffic.partition(b"\n")[0].split(b",")) == 10:
        (run_dir / "original_traffic.csv").write_bytes(traffic)
        with (trace / "traffic.csv").open("wb") as stream:
            for line in io.BytesIO(traffic):
                columns = line.split(b",")
                stream.write(b",".join(columns[:4] + columns[5:]))
    else:
        (trace / "traffic.csv").write_bytes(traffic)
    (trace / "network_attribute.txt").write_bytes(attributes)
    for name in NETWORK_FILES:
        shutil.copyfile(benchmark / name, trace / name)
    if fault.is_file():
        shutil.copyfile(fault, trace / fault.name)

    working_dir, env = runtime_environment(binary)
    command = [str(binary), "--standalone", str(trace)]
    if mtp_threads:
        command.append(f"--mtp-threads={mtp_threads}")
    suffix = f" (MTP threads: {mtp_threads})" if mtp_threads > 1 else ""
    print(f"NS-3-UB run: {run_dir}{suffix}", flush=True)
    error = None
    with (run_dir / "stdout.log").open("w") as stdout, (run_dir / "stderr.log").open("w") as stderr:
        try:
            with subprocess.Popen(
                command, cwd=working_dir, env=env,
                stdout=stdout, stderr=stderr, start_new_session=True,
            ) as process:
                try:
                    return_code = process.wait(timeout=timeout)
                except (subprocess.TimeoutExpired, KeyboardInterrupt):
                    # The host can spawn a separate process to parse traces.
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    raise
            exit_code = return_code if return_code >= 0 else 128 - return_code
            parse = re.findall(rb'^\s*global\s+UB_PARSE_TRACE_ENABLE\s+"([^"]+)"', attributes, re.M)
            if exit_code == 0 and parse and parse[-1].lower() in {b"true", b"1"}:
                # Invoke only the pinned tools, without interpolating paths into a shell.
                tools = ROOT / "sims/ns-3-ub/scratch/ns-3-ub-tools/trace_analysis"
                if not any((trace / "runlog").glob("TaskTrace*")):
                    exit_code, error = 1, "Trace parser failed: missing task traces"
                for script in ("task_statistics.py", "cal_throughput.py"):
                    if error:
                        break
                    result = subprocess.run([sys.executable, str(tools / script), str(trace), "false"],
                                            stdout=stdout, stderr=stderr, timeout=timeout)
                    if result.returncode:
                        exit_code, error = 1, f"Trace parser failed: {script}"
                        break
        except subprocess.TimeoutExpired:
            exit_code, error = 124, f"Simulation exceeded the {timeout:g}s wall-clock timeout"
        except KeyboardInterrupt:
            exit_code, error = 130, "Simulation interrupted"
        except OSError as launch_error:
            exit_code, error = 126, str(launch_error)
        if error:
            print(error, file=stderr)
    exit_code = write_results(run_dir, benchmark.name, tasks, traffic_hash, exit_code, error)
    if exit_code:
        print(f"Simulation failed ({exit_code}). See {run_dir / 'stderr.log'} and summary.json.", file=sys.stderr)
    return exit_code


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", nargs="?", type=Path, help="NS-3-UB benchmark directory")
    parser.add_argument("--benchmark", type=Path, help="NS-3-UB benchmark directory")
    parser.add_argument("--timeout", type=float, help="optional wall-clock timeout in seconds")
    parser.add_argument("--mtp-threads", type=int, default=0,
                        help="MTP worker threads (0/1 disables, >=2 enables multi-threaded simulation)")
    args = parser.parse_args()
    if (args.case is None) == (args.benchmark is None):
        parser.error("provide one benchmark directory, as an argument or with --benchmark")
    if args.timeout is not None and not 0 < args.timeout < float("inf"):
        parser.error("--timeout must be a finite positive number")
    if not 0 <= args.mtp_threads <= 0xFFFFFFFF:
        parser.error("--mtp-threads must be between 0 and 4294967295")
    try:
        return run((args.benchmark or args.case).expanduser().resolve(), args.timeout, args.mtp_threads)
    except (OSError, ValueError) as error:
        parser.exit(2, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    sys.exit(main())
