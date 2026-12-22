# Linux 工业数据采集与异常监测网关

版本 **0.5.0**。C++17 网关通过 Modbus TCP 轮询设备，使用 SQLite 持久化遥测并通过 MQTT QoS 1 上报。Qt 界面展示实时点位和本地异常，支持历史过滤、分页与 CSV 导出。

![WSLg 中的活动异常界面](docs/gateway-demo.png)

## 一键演示

- **Windows** 在资源管理器双击 `启动演示.cmd`。需要名为 `Ubuntu` 的 WSL 发行版和可用的 WSLg。
- **Linux 或 WSL 终端** 在仓库根目录运行 `bash tools/start_demo.sh`。图形演示需要可用的桌面会话。

首次使用在 Ubuntu 中安装依赖：

```bash
sudo apt install build-essential cmake ninja-build pkg-config libmodbus-dev \
  libpaho-mqtt-dev libsqlite3-dev qt6-base-dev qt6-qpa-plugins \
  nlohmann-json3-dev mosquitto python3 util-linux
```

启动器会增量构建并启动两台模拟设备、测试 Broker 和 Qt 界面。首次构建需要等待，后续启动复用已有产物。演示使用本机端口 15020、15021 和 18883。关闭 Qt 窗口会停止本次启动的后台进程，每次运行的数据库和日志保存在终端打印的目录。

WSLg 演示默认使用 XWayland 兼容设置。如果任务栏有图标而桌面上没有窗口，可查看 `/mnt/wslg/weston.log` 是否有 `rdp_allocate_shared_memory` 错误。保存所有 WSL 会话的工作后，可在 PowerShell 执行 `wsl --shutdown`，再双击启动器。此命令会停止所有正在运行的 WSL 发行版。

## 手动构建与测试

先安装上面的依赖。专项验证另外使用 `mosquitto-clients` 和 `sqlite3` 作为手动诊断工具。

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build --parallel 3
ctest --test-dir build --output-on-failure
./build/gateway --version
python3 -B tools/verify_release.py --build-dir build
```

[运行与故障排查](docs/运行与故障排查.md)提供手动启动双设备、Broker、CLI 和 Qt 的步骤，以及数据库归档与轮换流程。[发布验收摘要](docs/发布验收.md)记录适用范围和证据索引。

## 运行边界

- SQLite 提交成功后进入可恢复的待发送集合。MQTT QoS 1 允许重复，接收端按 `message_id` 去重。Broker PUBACK 表示 Broker 已确认。
- 告警在本地持久化。CSV 导出当前显示页，历史清理规则和磁盘容量限制见[架构与协议](docs/架构与协议.md)。
- 示例使用本机测试 Broker 和模拟设备。已验证范围为 WSL 模拟环境。实体设备、RS-485、物理断电和生产负载待验收。

libmodbus、Paho MQTT C、SQLite 和 Qt 等由系统开发包提供，各自适用上游许可证。原始参考包及其校验清单对应历史开发工作区。自研代码暂未声明开源许可证。
