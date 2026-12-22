#!/usr/bin/env python3
"""Verify two persistent gateways, broker recovery and offline DB rotation."""

import argparse
from contextlib import ExitStack, closing
import json
from pathlib import Path
import re
import socket
import sqlite3
import subprocess
import tempfile
import time

from verify_m0 import ROOT


def wait_for(check, description, timeout=25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.1)
    raise RuntimeError(description)


def db_rows(path, sql):
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(sql).fetchall()
    except sqlite3.OperationalError as error:
        if (not path.exists()
                or getattr(error, "sqlite_errorcode", None) == sqlite3.SQLITE_BUSY
                or str(error) == "database is locked"
                or str(error).startswith("no such table: ")):
            return []
        raise


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
    if process.returncode != 0:
        raise RuntimeError(f"{process.args[0]}: exit={process.returncode}")


def verify(build, state):
    with ExitStack() as cleanup:
        def start(log, *argv):
            with (state / log).open("a") as output:
                process = subprocess.Popen(argv, stdout=output, stderr=subprocess.STDOUT)
            cleanup.callback(stop, process)
            return process

        # Reserve all ports together so no two services receive the same port.
        with ExitStack() as sockets:
            listeners = [sockets.enter_context(socket.socket()) for _ in range(3)]
            for listener in listeners:
                listener.bind(("127.0.0.1", 0))
            broker_port, *device_ports = [listener.getsockname()[1] for listener in listeners]

        broker_config = state / "broker.conf"
        broker_config.write_text(
            f"listener {broker_port} 127.0.0.1\nallow_anonymous true\nlog_type all\n",
            encoding="utf-8",
        )
        broker = start("broker.log", "mosquitto", "-c", broker_config)
        configs = []
        for index, port in enumerate(device_ports):
            mode = state / f"device-{index}.mode"
            mode.write_text("normal\n", encoding="utf-8")
            start(f"device-{index}.log", build / "modbus_sim", str(port), mode)
            config = json.loads((ROOT / "config/gateway.m5.json").read_text(encoding="utf-8"))
            config["gateway_id"] = f"release-{index}"
            config["mqtt"]["port"] = broker_port
            config["devices"] = config["devices"][:1]
            config["devices"][0]["port"] = port
            config["alarm"]["rules"] = [
                rule for rule in config["alarm"]["rules"] if rule["device_id"] == config["devices"][0]["id"]
            ]
            config["storage"]["path"] = str(state / f"gateway-{index}.db")
            configs.append(config)
        configs[0]["storage"]["max_bytes"] = 262144

        def gateway(config, log):
            path = state / f"{log}.json"
            path.write_text(json.dumps(config), encoding="utf-8")
            return start(f"{log}.log", build / "gateway", "--config", path)

        paths = [Path(config["storage"]["path"]) for config in configs]
        first = gateway(configs[0], "gateway-0")
        gateway(configs[1], "gateway-1")
        acked = "SELECT count(*) FROM ledger WHERE acked=1"
        def at_least_five(path, sql):
            rows = db_rows(path, sql)
            return bool(rows) and rows[0][0] >= 5

        wait_for(lambda: all(at_least_five(path, acked) for path in paths), "双实例上报失败")
        stop(broker)
        wait_for(lambda: all(at_least_five(path, "SELECT count(*) FROM outbox") for path in paths),
                 "Broker 故障未产生待补传数据")
        frozen = [db_rows(path, "SELECT id FROM outbox") for path in paths]
        start("broker.log", "mosquitto", "-c", broker_config)
        for path, records in zip(paths, frozen):
            if not records:
                raise RuntimeError("未能冻结待补传消息")
            last = max(records)[0]
            query = f"SELECT id FROM ledger WHERE acked=1 AND id<={last}"
            wait_for(lambda: set(records).issubset(db_rows(path, query)),
                     "Broker 恢复后积压未确认")

        def statistic(field):
            for line in (state / "gateway-0.log").read_text(encoding="utf-8").splitlines():
                if line.startswith("{") and line.endswith("}") and json.loads(line).get(field):
                    return True
            return False

        wait_for(lambda: statistic("database_near_limit"), "接近存储上限时未报告容量预警")
        wait_for(lambda: statistic("full_errors"), "小容量数据库未触发容量到限")
        stop(first)
        old = paths[0]
        if db_rows(old, "SELECT count(*) FROM outbox") != [(0,)]:
            raise RuntimeError("归档前仍有积压")
        archive = state / "archive.db"
        with closing(sqlite3.connect(old.as_uri() + "?mode=ro", uri=True)) as source:
            with closing(sqlite3.connect(archive)) as destination:
                source.backup(destination)
        if db_rows(archive, "PRAGMA integrity_check") != [("ok",)]:
            raise RuntimeError("归档库完整性检查失败")
        ids = "SELECT message_id FROM ledger ORDER BY id"
        archived = db_rows(archive, ids)
        if archived != db_rows(old, ids):
            raise RuntimeError("归档后消息记录不一致")
        new = state / "rotated.db"
        configs[0]["storage"]["path"] = str(new)
        configs[0]["storage"]["max_bytes"] = configs[1]["storage"]["max_bytes"]
        gateway(configs[0], "rotated")
        wait_for(lambda: at_least_five(new, acked), "轮换后未恢复采集")
        if set(archived).intersection(db_rows(new, ids)):
            raise RuntimeError("轮换前后消息 ID 重复")
        clients = set(re.findall(r" as ([0-9a-f]{32}) \(", (state / "broker.log").read_text(encoding="utf-8")))
        if len(clients) != 3:
            raise RuntimeError("Broker 未观察到三个不同的运行实例客户端 ID")
        return {"archived_messages": len(archived), "broker_client_ids": len(clients)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    args = parser.parse_args()
    state = Path(tempfile.mkdtemp(prefix="gateway-release-"))
    print(f"logs={state}", flush=True)
    print(json.dumps({"status": "PASS", **verify(args.build_dir.resolve(), state)}))


if __name__ == "__main__":
    main()
