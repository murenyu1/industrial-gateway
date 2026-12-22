#!/usr/bin/env python3
"""M0 real environment/build/dependency/broker checks; GUI observation is separate."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import time
import uuid


ROOT = Path(__file__).resolve().parent.parent


def save_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def verify_archives():
    directories = ("参考源码", "上游源码归档")
    if not any((ROOT / directory).exists() for directory in directories):
        return {"status": "NOT_PRESENT", "checked": 0}
    manifest = json.loads((ROOT / "文件校验清单.json").read_text(encoding="utf-8-sig"))
    expected = {}
    for entry in manifest["files"]:
        name = entry["path"]
        if name.startswith(("参考源码/", "上游源码归档/")):
            path = (ROOT / name).resolve()
            if not path.is_relative_to(ROOT):
                raise RuntimeError("校验清单路径越界")
            expected[name] = entry["sha256"]
            actual = hashlib.sha256(path.read_bytes()).hexdigest()
            if actual != entry["sha256"]:
                raise RuntimeError(f"参考文件发生变化：{name}")
    actual_files = {
        path.relative_to(ROOT).as_posix()
        for directory in directories
        for path in (ROOT / directory).rglob("*") if path.is_file()
    }
    if actual_files != set(expected):
        raise RuntimeError("参考目录文件集合与原清单不符")
    return {"checked": len(expected), "mismatches": 0, "extra_or_missing": 0}


class Checks:
    def __init__(self, directory):
        self.directory = directory
        self.commands = []

    def run(self, name, command, timeout=120, expected=0):
        started = time.monotonic()
        try:
            result = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, timeout=timeout, check=False)
            output, code = result.stdout, result.returncode
        except subprocess.TimeoutExpired as error:
            output, code = (error.stdout or b"") + b"\nTIMEOUT\n", 124
        (self.directory / f"{name}.log").write_bytes(output)
        entry = {"name": name, "argv": [str(arg) for arg in command], "exit_code": code,
                 "expected_exit": expected, "seconds": round(time.monotonic() - started, 3),
                 "log": f"{name}.log"}
        self.commands.append(entry)
        save_json(self.directory / "commands.json", self.commands)
        print(f"{name}: exit={code}, expected={expected}", flush=True)
        if code != expected:
            raise RuntimeError(f"{name} 失败，详见 {self.directory / (name + '.log')}")
        return output

    def broker(self):
        # Fail on an occupied fixed port, never stop someone else's broker.
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 18883))
        identity = uuid.uuid4().hex
        topic = f"industrial-gateway/m0/{identity}"
        payload = json.dumps({"probe": identity, "value": 42}, separators=(",", ":"))
        client = f"m0-sub-{identity}"
        broker_command = ["mosquitto", "-c", str(ROOT / "config/mosquitto.test.conf")]
        sub_command = ["mosquitto_sub", "-h", "127.0.0.1", "-p", "18883", "-i", client,
                       "-t", topic, "-q", "1", "-C", "1", "-W", "8"]
        log_path = self.directory / "broker.log"
        subscriber = None
        broker = None
        started = time.monotonic()
        try:
            with log_path.open("wb") as log:
                broker = subprocess.Popen(broker_command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
                deadline = time.monotonic() + 8
                while True:
                    if broker.poll() is not None:
                        raise RuntimeError("测试 Broker 提前退出")
                    try:
                        with socket.create_connection(("127.0.0.1", 18883), timeout=0.2):
                            break
                    except OSError:
                        if time.monotonic() > deadline:
                            raise RuntimeError("测试 Broker 启动超时")
                        time.sleep(0.05)
                subscriber = subprocess.Popen(sub_command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                while f"Sending SUBACK to {client}" not in log_path.read_text(errors="replace"):
                    if subscriber.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError("订阅确认超时或订阅进程提前退出")
                    time.sleep(0.05)
                self.run("broker_publish", ["mosquitto_pub", "-h", "127.0.0.1", "-p", "18883",
                         "-t", topic, "-q", "1", "-m", payload], timeout=8)
                received, errors = subscriber.communicate(timeout=10)
                (self.directory / "broker_subscribe.log").write_bytes(received + errors)
                if subscriber.returncode != 0 or received.decode().rstrip("\n") != payload:
                    raise RuntimeError("Broker 订阅返回码或负载与发送值不一致")
                save_json(self.directory / "broker-result.json", {
                    "broker_argv": broker_command, "subscriber_argv": sub_command,
                    "topic": topic, "sent": payload, "received": received.decode().rstrip("\n"),
                    "subscriber_exit": subscriber.returncode, "qos": 1,
                    "subscription_barrier": "observed broker SUBACK", "seconds": time.monotonic() - started})
        finally:
            for process in (subscriber, broker):
                if process is not None and process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
            if broker is not None:
                save_json(self.directory / "broker-cleanup.json", {
                    "owned_broker_pid": broker.pid, "broker_exit": broker.returncode,
                    "subscriber_exit": subscriber.returncode if subscriber else None,
                    "only_owned_processes_stopped": True})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    options = parser.parse_args()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    directory = options.evidence_dir.resolve() / ("verification-" + stamp)
    directory.mkdir(parents=True)
    build = options.build_dir.resolve()
    if build == ROOT or build.is_relative_to(ROOT):
        raise RuntimeError("Linux 构建目录应位于批准的 Linux 文件系统目录")
    checks = Checks(directory)
    summary = {"started_utc": stamp, "status": "FAIL", "gui": "separate-required-observation"}
    try:
        save_json(directory / "environment.json", {
            "platform": platform.platform(), "python": sys.version, "uid": os.getuid(),
            "source": str(ROOT), "build": str(build),
            "display": os.environ.get("DISPLAY"), "wayland_display": os.environ.get("WAYLAND_DISPLAY"),
            "os_release": Path("/etc/os-release").read_text()})
        summary["archives_before"] = verify_archives()
        for command in ("cmake", "ninja", "g++", "git", "python3"):
            checks.run("version_" + command.replace("+", "p"), [command, "--version"])
        checks.run("package_versions", ["dpkg-query", "-W", "-f=${binary:Package}\t${Version}\n",
                   "build-essential", "cmake", "ninja-build", "pkg-config", "gdb", "libmodbus-dev",
                   "libpaho-mqtt-dev", "libsqlite3-dev", "qt6-base-dev", "qt6-base-dev-tools",
                   "qt6-qpa-plugins", "nlohmann-json3-dev", "mosquitto", "mosquitto-clients", "sqlite3"])
        checks.run("configure", ["cmake", "-S", str(ROOT), "-B", str(build), "-G", "Ninja",
                   "-DCMAKE_BUILD_TYPE=Debug", "-DBUILD_TESTING=ON"])
        checks.run("build", ["cmake", "--build", str(build)], timeout=180)
        checks.run("ctest", ["ctest", "--test-dir", str(build), "--output-on-failure"])
        checks.run("startup", [str(build / "gateway")])
        checks.run("self_check", [str(build / "gateway"), "--self-check"])
        checks.run("config_check", [str(build / "gateway"), "--check-config", str(ROOT / "config/gateway.example.json")])
        checks.run("invalid_cli", [str(build / "gateway"), "--invalid-option"], expected=2)
        checks.run("missing_config", [str(build / "gateway"), "--check-config", str(directory / "missing.json")], expected=1)
        checks.broker()
        summary["archives_after"] = verify_archives()
        summary["status"] = "PASS"
    except Exception as error:
        summary["error"] = str(error)
        print(f"检查失败：{error}", file=sys.stderr)
    finally:
        summary["commands"] = checks.commands
        save_json(directory / "summary.json", summary)
        save_json(options.evidence_dir.resolve() / "latest-verification.json", {
            "directory": str(directory.relative_to(options.evidence_dir.resolve())), "status": summary["status"]})
    print(json.dumps({"status": summary["status"], "evidence": str(directory)}, ensure_ascii=False))
    return 0 if summary["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
