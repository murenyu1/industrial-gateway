#!/usr/bin/env bash
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$root"

for command in cmake ninja c++ pkg-config python3 mosquitto flock; do
    if ! command -v "$command" >/dev/null; then
        printf '缺少命令 %s，请先按 README 安装演示依赖。\n' "$command" >&2
        exit 1
    fi
done
if [[ -z ${DISPLAY:-} && -z ${WAYLAND_DISPLAY:-} && -z ${QT_QPA_PLATFORM:-} ]]; then
    printf '未检测到图形会话，请在 Linux 桌面或启用 WSLg 的 Ubuntu 中运行。\n' >&2
    exit 1
fi
if [[ -n ${WSL_DISTRO_NAME:-} && -d /mnt/wslg && -n ${DISPLAY:-} && -z ${QT_QPA_PLATFORM:-} ]]; then
    # Use the XWayland settings validated in the visible WSLg demo.
    export QT_QPA_PLATFORM=xcb
    export QT_XCB_NO_MITSHM=${QT_XCB_NO_MITSHM:-1}
    export QT_XCB_GL_INTEGRATION=${QT_XCB_GL_INTEGRATION:-none}
fi

state_root="${XDG_STATE_HOME:-$HOME/.local/state}/industrial-gateway/demo"
mkdir -p "$state_root"
exec 9>"$state_root/launch.lock"
if ! flock -n 9; then
    printf '已有演示正在启动或运行，请先关闭其窗口。\n' >&2
    exit 1
fi

python3 - <<'PY'
from contextlib import ExitStack
import socket

with ExitStack() as stack:
    for port in (15020, 15021, 18883):
        listener = stack.enter_context(socket.socket())
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind(("127.0.0.1", port))
        except OSError as error:
            raise SystemExit(f"无法使用本地端口 {port}：{error}。请关闭占用进程后重试。")
PY

# Use a separate Linux build directory for each source checkout.
source_hash="$(printf '%s' "$root" | sha256sum)"
build="${XDG_CACHE_HOME:-$HOME/.cache}/industrial-gateway/${source_hash%% *}"
if ! cmake -S "$root" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=OFF; then
    printf '配置构建失败，请核对上方错误和 README 中的依赖清单。\n' >&2
    exit 1
fi
cmake --build "$build" --parallel 3 --target gateway_gui modbus_sim

state="$(mktemp -d "$state_root/session.XXXXXX")"
printf '演示日志和数据库目录为 %s\n' "$state"
printf 'normal\n' > "$state/device-a.mode"
printf 'normal\n' > "$state/device-b.mode"
python3 - "$state" <<'PY'
import json
import sys
from pathlib import Path

state = Path(sys.argv[1])
config = json.loads(Path("config/gateway.m5.json").read_text(encoding="utf-8"))
config["storage"]["path"] = str(state / "gateway.db")
(state / "gateway.json").write_text(json.dumps(config), encoding="utf-8")
PY

pids=()
cleanup() {
    if (( ${#pids[@]} > 0 )); then
        kill "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

"$build/modbus_sim" 15020 "$state/device-a.mode" > "$state/device-a.log" 2>&1 & pids+=("$!")
"$build/modbus_sim" 15021 "$state/device-b.mode" > "$state/device-b.log" 2>&1 & pids+=("$!")
mosquitto -c "$root/config/mosquitto.test.conf" > "$state/broker.log" 2>&1 & pids+=("$!")

python3 - "${pids[@]}" <<'PY'
import os
import socket
import sys
import time

services = zip((15020, 15021, 18883), map(int, sys.argv[1:]))
deadline = time.monotonic() + 8
for port, pid in services:
    while True:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            raise SystemExit(f"端口 {port} 对应的演示进程已退出，请查看本次日志。")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                break
        except OSError:
            if time.monotonic() >= deadline:
                raise SystemExit(f"等待端口 {port} 就绪超时，请查看本次日志。")
            time.sleep(0.1)
PY

"$build/gateway_gui" --config "$state/gateway.json" > "$state/gateway.log" 2>&1 &
gui=$!
pids+=("$gui")
status=0
wait "$gui" || status=$?
unset 'pids[3]'
if (( status != 0 )); then
    printf '网关界面退出码为 %s，请查看 %s/gateway.log。\n' "$status" "$state" >&2
fi
exit "$status"
