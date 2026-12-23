#!/usr/bin/env python3
"""Run all 30 cases from a benchmark catalog with a bounded number of parallel simulations."""

from __future__ import annotations

import argparse
import csv
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CASES_ROOT = ROOT / "benchmark/ns3ub/cases"
CATALOG = CASES_ROOT / "集合通信"
RUNNER = ROOT / "scripts/run_ns3ub.py"
INDEX_COLUMNS = (
    "case_id", "case_name", "topology_name", "topology_file", "case_dir", "result_dir",
    "exit_code", "simulation_status", "completed_flows", "total_flows",
    "simulation_time_ns", "makespan_ns", "average_flow_completion_time_ns",
)


class Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, data):
        for stream in self.streams:
            stream.write(data)
        return len(data)

    def flush(self):
        for stream in self.streams:
            stream.flush()


@dataclass
class CaseResult:
    case_id: int
    case: Path
    result_dir: Path | None
    exit_code: int
    elapsed: float
    summary: dict


def resolve_cases_dir(value: Path) -> Path:
    value = value.expanduser()
    candidates = ([value] if value.is_absolute()
                  else [ROOT / value, Path.cwd() / value, CASES_ROOT / value])
    for candidate in candidates:
        if candidate.is_dir():
            return candidate.resolve()
    raise ValueError(f"case directory does not exist: {value}")


def discover_cases(catalog: Path) -> list[tuple[int, Path]]:
    cases = {}
    for traffic in catalog.glob("**/[0-9][0-9]_*/traffic.csv"):
        case = traffic.parent
        case_id = int(case.name.split("_", 1)[0])
        cases[case_id] = case
    missing = [case_id for case_id in range(1, 31) if case_id not in cases]
    if missing:
        raise ValueError(f"missing case directories for IDs: {missing}")
    return sorted(cases.items())


def run_dirs(case: Path) -> set[str]:
    runs = case / "runs"
    if not runs.is_dir():
        return set()
    return {path.name for path in runs.iterdir() if path.is_dir()}


def read_summary(result_dir: Path | None) -> dict:
    if result_dir is None or not (result_dir / "summary.json").is_file():
        return {}
    try:
        return json.loads((result_dir / "summary.json").read_text())
    except (OSError, ValueError):
        return {}


def display_path(path: Path | None) -> str:
    if path is None:
        return "-"
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def topology_info(case: Path) -> tuple[str, str]:
    topology = case / "topology.csv"
    try:
        resolved = topology.resolve(strict=True)
    except OSError:
        return case.name, display_path(topology)
    return resolved.parent.name, display_path(resolved)


def is_success(result: CaseResult) -> bool:
    return result.exit_code == 0 and result.summary.get("simulation_status") == "success"


def result_dir_from_text(value: str | None) -> Path | None:
    if not value or value == "-":
        return None
    path = Path(value)
    return path if path.is_absolute() else ROOT / path


def save_progress(path: Path, results: dict[int, CaseResult], stamp: str) -> None:
    payload = {
        "stamp": stamp,
        "cases": {
            str(case_id): {
                "result_dir": display_path(result.result_dir) if result.result_dir else None,
                "exit_code": result.exit_code,
                "elapsed": result.elapsed,
                "summary": result.summary,
            }
            for case_id, result in sorted(results.items())
        },
    }
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    os.replace(temporary, path)


def load_progress(path: Path, cases: list[tuple[int, Path]]) -> dict[int, CaseResult]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        print(f"警告：无法读取 {path}，将从头开始：{error}", file=sys.stderr, flush=True)
        return {}
    case_map = dict(cases)
    results = {}
    entries = payload.get("cases", {}) if isinstance(payload, dict) else {}
    for key, entry in entries.items():
        try:
            case_id = int(key)
            if case_id not in case_map or not isinstance(entry, dict):
                continue
            summary = entry.get("summary")
            results[case_id] = CaseResult(
                case_id=case_id,
                case=case_map[case_id],
                result_dir=result_dir_from_text(entry.get("result_dir")),
                exit_code=int(entry.get("exit_code", 1)),
                elapsed=float(entry.get("elapsed", 0.0)),
                summary=summary if isinstance(summary, dict) else {},
            )
        except (TypeError, ValueError):
            continue
    return results


def terminate_processes(state: dict, lock: threading.Lock) -> None:
    with lock:
        processes = list(state["processes"].values())
    for process in processes:
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGINT)
            except ProcessLookupError:
                pass
    deadline = time.monotonic() + 5
    while any(process.poll() is None for process in processes) and time.monotonic() < deadline:
        time.sleep(0.05)
    for process in processes:
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def execute(case_id: int, case: Path, timeout: float | None, mtp_threads: int,
            lock: threading.Lock, state: dict) -> CaseResult | None:
    command = [sys.executable, str(RUNNER), str(case)]
    if timeout is not None:
        command.extend(["--timeout", str(timeout)])
    if mtp_threads:
        command.extend(["--mtp-threads", str(mtp_threads)])
    before = run_dirs(case)
    started = time.monotonic()
    with lock:
        if state["stop"].is_set():
            return None
        state["active"][case_id] = case.name
        print(f"[{datetime.now():%H:%M:%S}] [开始 {case_id:02d}/30] {case.name} "
              f"(运行中 {len(state['active'])}/{state['jobs']})", flush=True)
        process = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True,
        )
        state["processes"][case_id] = process
        stop_now = state["stop"].is_set()
    if stop_now and process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGINT)
        except ProcessLookupError:
            pass
    try:
        stdout, stderr = process.communicate()
    finally:
        with lock:
            state["processes"].pop(case_id, None)

    returncode = process.returncode
    exit_code = returncode if returncode >= 0 else 128 - returncode
    new_dirs = [case / "runs" / name for name in run_dirs(case) - before]
    result_dir = max(new_dirs, key=lambda path: path.name) if new_dirs else None
    summary = read_summary(result_dir)
    interrupted = state["stop"].is_set()
    if exit_code != 0 and not interrupted:
        details = (stderr or stdout).strip()
        if details:
            with lock:
                print(details, file=sys.stderr, flush=True)

    elapsed = time.monotonic() - started
    result = CaseResult(case_id, case, result_dir, exit_code, elapsed, summary)
    with lock:
        state["active"].pop(case_id, None)
        if interrupted:
            print(f"[{datetime.now():%H:%M:%S}] [中断] {case_id:02d} {case.name} "
                  f"exit={exit_code} 耗时={elapsed:.1f}s", flush=True)
    return result


def report_completion(result: CaseResult, state: dict, lock: threading.Lock) -> None:
    with lock:
        state["completed"] += 1
        status = result.summary.get("simulation_status", "failed")
        print(f"[{datetime.now():%H:%M:%S}] [完成 {state['completed']:02d}/30] "
              f"{result.case_id:02d} {result.case.name} exit={result.exit_code} "
              f"status={status} 耗时={result.elapsed:.1f}s "
              f"(运行中 {len(state['active'])}/{state['jobs']}) "
              f"-> {display_path(result.result_dir)}", flush=True)


def write_index(results: list[CaseResult], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(INDEX_COLUMNS)
        for result in sorted(results, key=lambda item: item.case_id):
            summary = result.summary
            topology_name, topology_file = topology_info(result.case)
            writer.writerow((
                result.case_id,
                result.case.name,
                topology_name,
                topology_file,
                display_path(result.case),
                display_path(result.result_dir),
                result.exit_code,
                summary.get("simulation_status", "failed"),
                summary.get("completed_flows", ""),
                summary.get("total_flows", ""),
                summary.get("simulation_time_ns", ""),
                summary.get("makespan_ns", ""),
                summary.get("average_flow_completion_time_ns", ""),
            ))


def resolve_resume_dir(value: str, catalog: Path) -> Path:
    if value == "latest":
        directories = sorted(
            path for path in (catalog / "summary_result").glob("runs_summary_*")
            if path.is_dir()
        )
        if not directories:
            raise ValueError("no runs_summary_* directory found for --resume")
        return directories[-1]
    candidate = Path(value).expanduser()
    if not candidate.is_dir():
        alternative = catalog / "summary_result" / value
        if alternative.is_dir():
            candidate = alternative
    if not candidate.is_dir():
        raise ValueError(f"resume directory does not exist: {value}")
    return candidate.resolve()


def raise_keyboard_interrupt(signum, frame):
    raise KeyboardInterrupt


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=2, help="parallel simulations (default: 2)")
    parser.add_argument("--cases-dir", type=Path, default=CATALOG, metavar="CASES_DIR",
                        help="case catalog directory (default: benchmark/ns3ub/cases/集合通信; "
                             "e.g. benchmark/ns3ub/cases/test-192switch or test-192switch)")
    parser.add_argument("--timeout", type=float, help="wall-clock timeout per case in seconds")
    parser.add_argument("--mtp-threads", type=int, default=0,
                        help="MTP worker threads per simulation (0/1 disables, >=2 enables MTP)")
    parser.add_argument("--index", type=Path,
                        help="result index CSV path (default: <summary_result>/runs_summary_<time>/runs_summary.csv)")
    parser.add_argument("--resume", nargs="?", const="latest", metavar="SUMMARY_DIR",
                        help="resume an interrupted run (default: latest summary_result "
                             "directory under --cases-dir)")
    parser.add_argument("--skip-failed", "--ignore-failed", action="store_true",
                        dest="skip_failed",
                        help="with --resume, skip previously failed cases and run unstarted cases")
    args = parser.parse_args()
    if args.skip_failed and args.resume is None:
        parser.error("--skip-failed requires --resume")
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    if args.timeout is not None and not 0 < args.timeout < float("inf"):
        parser.error("--timeout must be a finite positive number")
    if not 0 <= args.mtp_threads <= 0xFFFFFFFF:
        parser.error("--mtp-threads must be between 0 and 4294967295")
    threads_per_sim = max(1, args.mtp_threads)
    cpus = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else (os.cpu_count() or 1)
    if args.jobs * threads_per_sim > cpus:
        parser.error(f"--jobs * threads per simulation ({args.jobs} * {threads_per_sim} = "
                     f"{args.jobs * threads_per_sim}) exceeds available CPUs ({cpus})")
    if not RUNNER.is_file():
        parser.error(f"missing runner: {RUNNER}")

    try:
        cases_dir = resolve_cases_dir(args.cases_dir)
        cases = discover_cases(cases_dir)
    except ValueError as error:
        parser.error(str(error))

    resume_dir = None
    if args.resume is not None:
        try:
            resume_dir = resolve_resume_dir(args.resume, cases_dir)
        except ValueError as error:
            parser.error(str(error))
    if resume_dir is not None:
        summary_dir = resume_dir
        stamp = summary_dir.name
    else:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        summary_dir = cases_dir / "summary_result" / f"runs_summary_{stamp}"
        summary_dir.mkdir(parents=True, exist_ok=True)
    progress_path = summary_dir / "progress.json"
    index = args.index or summary_dir / "runs_summary.csv"

    results = load_progress(progress_path, cases) if resume_dir is not None else {}
    succeeded_ids = {case_id for case_id, result in results.items() if is_success(result)}
    ignored_ids = ({case_id for case_id in results if case_id not in succeeded_ids}
                   if args.skip_failed else set())
    skipped_ids = succeeded_ids | ignored_ids
    pending = deque((case_id, case) for case_id, case in cases if case_id not in skipped_ids)

    log_file = (summary_dir / "std_out.log").open(
        "a" if resume_dir is not None else "w", encoding="utf-8", buffering=1,
    )
    original_stdout, original_stderr = sys.stdout, sys.stderr
    sys.stdout = Tee(original_stdout, log_file)
    sys.stderr = Tee(original_stderr, log_file)
    original_sigterm = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, raise_keyboard_interrupt)
    lock = threading.Lock()
    stop_event = threading.Event()
    state = {
        "jobs": args.jobs,
        "active": {},
        "completed": len(skipped_ids),
        "processes": {},
        "stop": stop_event,
    }
    pool = ThreadPoolExecutor(max_workers=args.jobs)
    interrupted = False
    failed = False
    try:
        if resume_dir is not None:
            print(f"\n===== 续跑 {datetime.now():%Y-%m-%d %H:%M:%S} "
                  f"(已有成功 {len(succeeded_ids)}/30，忽略失败 {len(ignored_ids)} 个) =====",
                  flush=True)
        print(f"结果目录：{display_path(summary_dir)}", flush=True)
        print(f"共 {len(cases)} 个案例，并行度 {args.jobs}，MTP 线程数 {args.mtp_threads}，"
              f"本次待执行 {len(pending)} 个", flush=True)
        for case_id, case in cases:
            if case_id in succeeded_ids:
                print(f"[跳过 {case_id:02d}/30] {case.name} 已完成 "
                      f"-> {display_path(results[case_id].result_dir)}", flush=True)
            elif case_id in ignored_ids:
                print(f"[忽略失败 {case_id:02d}/30] {case.name} "
                      f"exit={results[case_id].exit_code} "
                      f"-> {display_path(results[case_id].result_dir)}", flush=True)
        started = time.monotonic()
        in_flight = {}
        while pending or in_flight:
            while pending and len(in_flight) < args.jobs and not stop_event.is_set():
                case_id, case = pending.popleft()
                future = pool.submit(execute, case_id, case, args.timeout, args.mtp_threads,
                                     lock, state)
                in_flight[future] = (case_id, case)
            if not in_flight:
                break
            done, _ = wait(tuple(in_flight), timeout=0.5, return_when=FIRST_COMPLETED)
            for future in done:
                case_id, case = in_flight.pop(future)
                result = future.result()
                if result is not None and not stop_event.is_set():
                    results[result.case_id] = result
                    save_progress(progress_path, results, stamp)
                    report_completion(result, state, lock)
            if stop_event.is_set():
                break
    except KeyboardInterrupt:
        interrupted = True
        stop_event.set()
        print("\n收到中断信号，正在停止运行中的仿真并保存进度...", flush=True)
    finally:
        if stop_event.is_set():
            terminate_processes(state, lock)
        pool.shutdown(wait=True, cancel_futures=True)
        signal.signal(signal.SIGTERM, original_sigterm)
        try:
            write_index(list(results.values()), index)
            if interrupted:
                succeeded = sum(1 for result in results.values() if is_success(result))
                print(f"已中断：已成功 {succeeded}/{len(cases)}，进度保存在 "
                      f"{display_path(progress_path)}", flush=True)
                print(f"续跑命令：python3 {display_path(Path(__file__).resolve())} --cases-dir "
                      f"{display_path(cases_dir)} --resume {display_path(summary_dir)}", flush=True)
            else:
                failures = [result for result in results.values() if not is_success(result)]
                elapsed_total = time.monotonic() - started if "started" in locals() else 0.0
                print(f"\n全部结束：成功 {len(results) - len(failures)}/{len(cases)}，"
                      f"总耗时 {elapsed_total:.1f}s", flush=True)
                print(f"结果索引：{display_path(index)}", flush=True)
                print(f"执行日志：{display_path(summary_dir / 'std_out.log')}", flush=True)
                print("案例ID  状态     结果文件夹")
                for result in sorted(results.values(), key=lambda item: item.case_id):
                    status = result.summary.get("simulation_status", "failed")
                    print(f"{result.case_id:>4}    {status:<7} "
                          f"{display_path(result.result_dir)}")
                if failures:
                    print(f"存在 {len(failures)} 个失败案例，可使用 --resume "
                          f"{display_path(summary_dir)} 重试", flush=True)
                failed = bool(failures)
        finally:
            sys.stdout.flush()
            sys.stderr.flush()
            sys.stdout, sys.stderr = original_stdout, original_stderr
            log_file.close()
    if interrupted:
        return 130
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
