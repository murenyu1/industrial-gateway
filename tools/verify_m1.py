#!/usr/bin/env python3
"""M1 real Modbus/MQTT acceptance with bounded fault scenarios and raw evidence."""

import argparse
import copy
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import signal
import socket
import subprocess
import sys
import threading
import time

from verify_m0 import Checks, ROOT, save_json, verify_archives


EXPECTED = {"u16": (65535, "uint16"), "i16": (-1234, "int16"),
            "u32": (305419896, "uint32"), "i32": (-123456, "int32"),
            "float": (1.25, "float32"), "swap16": (4660, "uint16"),
            "swap32": (305419896, "uint32")}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class Scenario:
    def __init__(self, build, directory):
        self.build = build
        self.directory = directory
        self.processes = []
        self.handles = []
        self.messages = []
        self.reader_errors = []
        self.lock = threading.Lock()
        self.phases = []
        self.results = {}
        self.subscriber = None
        self.reader = None
        self.broker_count = 0
        self.template = json.loads((ROOT / "config/gateway.m1.json").read_text())
        self.mode_files = [directory / f"device-{i}.mode" for i in range(2)]
        self.sims = [None, None]
        self.gateway = None
        self.run_id = None
        self.sequence_contents = {}

    def launch(self, name, argv, pipe=False):
        handle = (self.directory / f"{name}.log").open("wb")
        self.handles.append(handle)
        process = subprocess.Popen([str(arg) for arg in argv], cwd=ROOT,
                                   stdout=subprocess.PIPE if pipe else handle,
                                   stderr=handle, text=pipe, bufsize=1 if pipe else -1)
        record = {"name": name, "argv": [str(arg) for arg in argv], "pid": process.pid,
                  "process": process, "log": f"{name}.log"}
        self.processes.append(record)
        return process

    def stop(self, process, limit=5):
        if process is None:
            return 0
        started = time.monotonic()
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
        try:
            code = process.wait(timeout=limit)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)
            raise RuntimeError(f"进程 {process.pid} 超过 {limit}s 未退出，已清理本测试进程")
        return code, time.monotonic() - started

    def wait_port(self, port, process):
        def listening():
            require(process.poll() is None, f"监听进程提前退出：{port}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                    return True
            except OSError:
                return False
        self.until(listening, 4, f"端口 {port} 未就绪")

    def until(self, predicate, timeout, message):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            if self.gateway is not None:
                require(self.gateway.poll() is None, "网关运行中提前退出")
            require(not self.reader_errors, f"订阅读取错误：{self.reader_errors}")
            time.sleep(0.02)
        raise RuntimeError(message)

    def sleep(self, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if self.gateway is not None:
                require(self.gateway.poll() is None, "网关运行中提前退出")
            require(not self.reader_errors, f"订阅读取错误：{self.reader_errors}")
            time.sleep(min(0.05, max(0, deadline - time.monotonic())))

    def phase(self, name):
        self.phases.append({"name": name, "monotonic": time.monotonic(),
                            "utc": datetime.now(timezone.utc).isoformat()})
        save_json(self.directory / "phases.json", self.phases)
        print(f"scenario: {name}", flush=True)

    def mode(self, index, mode):
        temporary = self.mode_files[index].with_suffix(".tmp")
        temporary.write_text(mode + "\n")
        os.replace(temporary, self.mode_files[index])

    def simulator(self, index):
        self.mode(index, "normal")
        self.sims[index] = self.launch(f"sim-{index}-{len(self.processes)}",
                                      [self.build / "modbus_sim", 15020 + index, self.mode_files[index]])
        self.wait_port(15020 + index, self.sims[index])

    def start_broker(self):
        self.broker_count += 1
        name = f"broker-{self.broker_count}"
        self.broker_log = self.directory / f"{name}.log"
        self.broker = self.launch(name, ["mosquitto", "-c", ROOT / "config/mosquitto.test.conf", "-v"])
        self.wait_port(18883, self.broker)

    def subscribe(self):
        self.sub_client = f"m1-verify-{os.getpid()}"
        self.subscriber = self.launch("subscribe", ["mosquitto_sub", "-h", "127.0.0.1", "-p", "18883",
            "-i", self.sub_client, "-t", "industrial-gateway/+/telemetry", "-q", "1"], pipe=True)
        self.reader = threading.Thread(target=self.read_messages, daemon=True)
        self.reader.start()
        self.subscribed()

    def subscribed(self):
        self.until(lambda: f"Sending SUBACK to {self.sub_client}" in self.broker_log.read_text(errors="replace"),
                   5, "订阅未收到真实 SUBACK")

    def read_messages(self):
        try:
            with (self.directory / "received.jsonl").open("w", encoding="utf-8") as output:
                for line in self.subscriber.stdout:
                    message = json.loads(line)
                    entry = {"received_utc": time.time(), "received_monotonic": time.monotonic(), "message": message}
                    output.write(json.dumps(entry, ensure_ascii=False) + "\n")
                    output.flush()
                    with self.lock:
                        self.messages.append(entry)
        except Exception as error:
            self.reader_errors.append(str(error))

    def records(self, since=0, device=None, quality=None, point=None, run_id=None):
        with self.lock:
            return [entry for entry in self.messages
                    if entry["received_monotonic"] >= since
                    and entry["message"]["gateway_id"] == (run_id or self.run_id)
                    and (device is None or entry["message"]["device_id"] == device)
                    and (quality is None or entry["message"]["quality"] == quality)
                    and (point is None or entry["message"]["point_id"] == point)]

    def start_gateway(self, name, capacity=1024):
        self.run_id = "m1-" + name
        config = copy.deepcopy(self.template)
        config["gateway_id"] = self.run_id
        config["queue_capacity"] = capacity
        path = self.directory / f"config-{name}.json"
        save_json(path, config)
        self.gateway_log = self.directory / f"gateway-{name}.log"
        self.gateway = self.launch(f"gateway-{name}", [self.build / "gateway", "--config", path])
        return time.monotonic()

    def wait_good(self, device, since, timeout=5):
        self.until(lambda: len({entry["message"]["point_id"] for entry in
                                self.records(since, device, "good")}) == len(EXPECTED),
                   timeout, f"{device} 未在 {timeout}s 内恢复全部有效点位")
        return time.monotonic() - since

    def validate_messages(self):
        with self.lock:
            records = list(self.messages)
        for entry in records:
            message = entry["message"]
            require(message["schema_version"] == 2 and message["message_type"] == "telemetry", "消息协议错误")
            require(message["device_id"] in ("device-a", "device-b"), "未知设备标识")
            require(message["point_id"] in EXPECTED, "未知点位标识")
            expected, kind = EXPECTED[message["point_id"]]
            require(message["data_type"] == kind, "消息类型不符")
            require(type(message["sequence"]) is int and message["sequence"] > 0, "序号非法")
            require(message["sampled_at"].endswith("Z"), "时间戳必须为UTC RFC3339")
            sampled = datetime.fromisoformat(message["sampled_at"].replace("Z", "+00:00")).timestamp()
            require(sampled <= entry["received_utc"] + 1, "消息时间超前超过1秒")
            require(message["device_state"] in ("online", "offline", "degraded"), "设备状态非法")
            if message["quality"] == "good":
                value = message["value"]
                require(type(value) in (int, float) and math.isfinite(value), "有效消息数值非法")
                tolerance = max(1e-5, abs(expected) * 1e-6) if kind == "float32" else 0
                require(abs(value - expected) <= tolerance, f"真实采样值不符：{message}")
            else:
                require(message["quality"] in ("read_error", "invalid_value") and message["value"] is None,
                        "失败质量必须明确且value为null")
            key = (message["gateway_id"], message["sequence"])
            content = json.dumps(message, sort_keys=True)
            require(key not in self.sequence_contents or self.sequence_contents[key] == content,
                    "同序号重复消息内容不一致")
            self.sequence_contents[key] = content
        require(not self.reader_errors, f"订阅线程错误：{self.reader_errors}")
        self.results["raw_messages"] = len(records)
        self.results["unique_messages"] = len(self.sequence_contents)

    def intervals(self, records, period_ms, minimum):
        unique = {entry["message"]["sequence"]: entry for entry in records}
        require(len(unique) >= minimum, f"有效采样数量不足：{len(unique)} < {minimum}")
        values = sorted(datetime.fromisoformat(entry["message"]["sampled_at"].replace("Z", "+00:00")).timestamp()
                        for entry in unique.values())
        gaps = [(later - earlier) * 1000 for earlier, later in zip(values, values[1:])]
        require(gaps and max(gaps) <= 1000, f"健康设备最大采样间隔超标：{max(gaps, default=0)}ms")
        errors = sorted(abs(gap - period_ms) for gap in gaps)
        p95 = errors[math.ceil(len(errors) * 0.95) - 1]
        return {"count": len(unique), "max_gap_ms": max(gaps), "p95_error_ms": p95}

    def stats(self):
        return [json.loads(line) for line in self.gateway_log.read_text().splitlines() if line.startswith("{")]

    def stop_gateway(self, name):
        process = self.gateway
        self.gateway = None
        code, seconds = self.stop(process, 5)
        require(seconds <= 5, f"{name} 停止耗时超过5秒：{seconds}")
        require(code == 0, f"{name} 网关退出码为 {code}")
        stats = self.stats()[-1]
        require(stats["event"] == "stopped" and not stats["fatal"], "缺少成功停止记录")
        require(stats["queue_depth"] == 0 and stats["inflight"] == 0, "停止后队列/在途未释放")
        require(stats["queue_high_water"] <= stats["queue_capacity"], "队列容量越界")
        require(stats["sampled"] == stats["published"] + stats["dropped_oldest"]
                + stats["stop_dropped"] + stats["inflight_dropped"], "最终样本数量不守恒")
        require(stats["popped"] == stats["published"] + stats["inflight_dropped"], "最终出队计数不守恒")
        self.results[name] = {"exit_code": code, "stop_seconds": seconds, "stats": stats}
        return stats

    def execute(self):
        for port in (15020, 15021, 18883):
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    probe.bind(("127.0.0.1", port))
                except OSError as error:
                    raise RuntimeError(f"测试端口已占用：{port}；不停止已有服务") from error
        self.simulator(0)
        self.simulator(1)
        self.start_broker()
        self.subscribe()
        start = self.start_gateway("baseline")
        self.wait_good("device-a", start)
        self.wait_good("device-b", start)
        self.phase("baseline-20s")
        start = time.monotonic()
        self.sleep(20)
        baseline = {}
        for device, period in (("device-a", 200), ("device-b", 500)):
            for point in EXPECTED:
                records = self.records(start, device, "good", point)
                result = self.intervals(records, period, int(20000 / period) - 5)
                require(result["p95_error_ms"] <= 150, f"采集周期p95误差超标：{result}")
                require(all(entry["received_utc"] - datetime.fromisoformat(
                    entry["message"]["sampled_at"].replace("Z", "+00:00")).timestamp() <= 2 for entry in records),
                    "正常接收延迟超过2秒")
                baseline[f"{device}/{point}"] = result
        self.results["baseline"] = baseline
        save_json(self.directory / "results.json", self.results)

        for fault in ("disconnect", "timeout", "illegal", "nan"):
            self.phase(f"device-a-{fault}")
            since = time.monotonic()
            if fault == "disconnect":
                self.stop(self.sims[0])
            else:
                self.mode(0, fault)
            quality = "invalid_value" if fault == "nan" else "read_error"
            self.until(lambda: self.records(since, "device-a", quality), 5, f"未观测到{fault}失败质量")
            self.sleep(2)
            isolation = {point: self.intervals(self.records(since, "device-b", "good", point), 500, 3)
                         for point in EXPECTED}
            if fault == "illegal":
                require(any(entry["message"]["device_state"] == "degraded"
                            for entry in self.records(since, "device-a", "read_error")),
                        "非法地址响应没有体现degraded状态")
            if fault == "nan":
                require(self.records(since, "device-a", "invalid_value", "float"), "NaN浮点没有标记无效")
            self.phase(f"device-a-{fault}-recover")
            recovery_start = time.monotonic()
            if fault == "disconnect":
                self.simulator(0)
            else:
                self.mode(0, "normal")
            recovery = self.wait_good("device-a", recovery_start)
            self.results[fault] = {"healthy_device": isolation, "recovery_seconds": recovery}
            self.validate_messages()
            save_json(self.directory / "results.json", self.results)
        self.stop_gateway("normal-stop")

        self.phase("broker-off-10s-capacity-4")
        start = self.start_gateway("queue-full", 4)
        self.until(lambda: self.records(start, "device-a", "good"), 5, "容量4场景未收到有效样本")
        self.until(lambda: len(self.stats()) >= 2, 3, "缺少周期统计")
        before = self.stats()[-1]["sampled"]
        self.stop(self.broker)
        self.sleep(10)
        during = self.stats()[-1]
        require(during["sampled"] > before + 100, "Broker离线时采集没有持续推进")
        require(during["queue_depth"] <= 4 and during["queue_high_water"] <= 4
                and during["dropped_oldest"] > 0, "容量4队列满策略未得到验证")
        self.phase("broker-recover")
        recovery_start = time.monotonic()
        self.start_broker()
        self.subscribed()
        self.until(lambda: self.records(recovery_start, "device-a", "good"),
                   max(0.01, 5 - (time.monotonic() - recovery_start)), "Broker恢复后未收到有效样本")
        require(time.monotonic() - recovery_start <= 5, "Broker恢复接收超过5秒")
        # Require a freshly sampled message rather than counting an old retry.
        recovery_utc = datetime.fromisoformat(self.phases[-1]["utc"]).timestamp()
        self.until(lambda: any(datetime.fromisoformat(entry["message"]["sampled_at"].replace("Z", "+00:00")).timestamp() >= recovery_utc
                   for entry in self.records(recovery_start, "device-a", "good")),
                   max(0.01, 5 - (time.monotonic() - recovery_start)), "恢复后没有新采样消息")
        self.results["broker-off"] = {"sampled_before": before, "stats_during": during,
                                       "recovery_seconds": time.monotonic() - recovery_start}
        self.stop_gateway("queue-full-stop")

        self.phase("stop-during-device-timeout")
        self.mode(0, "timeout")
        start = self.start_gateway("timeout-stop")
        self.until(lambda: self.records(start, "device-a", "read_error"), 5, "超时停止场景未触发读错误")
        self.stop_gateway("timeout-stop")
        self.mode(0, "normal")

        self.phase("stop-while-broker-unreachable")
        self.stop(self.broker)
        self.start_gateway("broker-stop", 4)
        self.sleep(2)
        self.stop_gateway("broker-stop")
        self.validate_messages()
        save_json(self.directory / "results.json", self.results)

    def cleanup(self):
        errors = []
        for record in reversed(self.processes):
            try:
                if record["process"].poll() is None:
                    self.stop(record["process"])
            except Exception as error:
                errors.append(str(error))
        if self.reader:
            self.reader.join(timeout=3)
            if self.reader.is_alive():
                errors.append("订阅读取线程未退出")
        for handle in self.handles:
            handle.close()
        save_json(self.directory / "processes.json", [
            {**{key: value for key, value in record.items() if key != "process"},
             "exit_code": record["process"].returncode} for record in self.processes])
        save_json(self.directory / "cleanup.json", {"only_owned_processes_stopped": True,
                  "all_reaped": all(record["process"].poll() is not None for record in self.processes),
                  "errors": errors})
        return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    options = parser.parse_args()
    build = options.build_dir.resolve()
    require(not build.is_relative_to(ROOT), "构建目录必须位于批准的Linux文件系统目录")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    directory = options.evidence_dir.resolve() / ("verification-" + stamp)
    directory.mkdir(parents=True)
    checks = Checks(directory)
    summary = {"status": "FAIL", "mode": "standard/self", "started_utc": stamp}
    scenario = None
    try:
        save_json(directory / "environment.json", {"platform": platform.platform(),
            "os_release": Path("/etc/os-release").read_text(), "python": sys.version,
            "uid": os.getuid(), "source": str(ROOT), "build": str(build)})
        summary["archives_before"] = verify_archives()
        checks.run("configure", ["cmake", "-S", str(ROOT), "-B", str(build), "-G", "Ninja",
                   "-DCMAKE_BUILD_TYPE=Debug", "-DBUILD_TESTING=ON"])
        checks.run("build", ["cmake", "--build", str(build), "--parallel", "4"], timeout=180)
        checks.run("ctest", ["ctest", "--test-dir", str(build), "--output-on-failure"])
        checks.run("v1_run_rejected", [str(build / "gateway"), "--config", str(ROOT / "config/gateway.example.json")], expected=1)
        checks.run("invalid_cli", [str(build / "gateway"), "--invalid-option"], expected=2)
        checks.run("missing_config", [str(build / "gateway"), "--config", str(directory / "missing.json")], expected=1)
        scenario = Scenario(build, directory)
        scenario.execute()
        summary["results"] = scenario.results
        summary["archives_after"] = verify_archives()
        summary["status"] = "PASS"
    except Exception as error:
        summary["error"] = str(error)
        print(f"M1 检查失败：{error}", file=sys.stderr, flush=True)
    finally:
        if scenario:
            cleanup_errors = scenario.cleanup()
            if cleanup_errors:
                summary["status"] = "FAIL"
                summary["cleanup_errors"] = cleanup_errors
        summary["commands"] = checks.commands
        save_json(directory / "summary.json", summary)
        save_json(options.evidence_dir.resolve() / "latest-verification.json", {
            "directory": directory.name, "status": summary["status"]})
    print(json.dumps({"status": summary["status"], "evidence": str(directory)}, ensure_ascii=False), flush=True)
    return 0 if summary["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
