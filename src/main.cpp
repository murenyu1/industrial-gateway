#include "gateway/config.h"
#include "gateway/runtime.h"

#include <csignal>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <modbus.h>
#include <MQTTClient.h>
#include <sqlite3.h>
#include <nlohmann/json.hpp>

namespace {
std::atomic<bool> interrupted{false};
static_assert(std::atomic<bool>::is_always_lock_free, "信号标记需要无锁原子操作");
void on_signal(int) { interrupted.store(true, std::memory_order_relaxed); }

int run_gateway(const gateway::Config& config)
{
    if (config.schema_version != 2 && config.schema_version != 3 && config.schema_version != 4) {
        throw std::runtime_error("采集运行需要 schema_version=2、3 或 4 配置");
    }
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    std::signal(SIGPIPE, SIG_IGN);
    gateway::Runtime runtime(config);
    return runtime.run([] { return interrupted.load(std::memory_order_relaxed); });
}

void self_check()
{
    std::unique_ptr<modbus_t, decltype(&modbus_free)> modbus(
        modbus_new_tcp("127.0.0.1", 15020), modbus_free);
    if (!modbus) {
        throw std::runtime_error("libmodbus 上下文创建失败");
    }
    sqlite3* database = nullptr;
    const int opened = sqlite3_open(":memory:", &database);
    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> db(database, sqlite3_close);
    if (opened != SQLITE_OK || sqlite3_exec(database, "SELECT 1", nullptr, nullptr, nullptr) != SQLITE_OK) {
        throw std::runtime_error("SQLite 内存数据库检查失败");
    }
    MQTTClient client = nullptr;
    const int created = MQTTClient_create(&client, "tcp://127.0.0.1:18883", "m0-self-check",
        MQTTCLIENT_PERSISTENCE_NONE, nullptr);
    if (created != MQTTCLIENT_SUCCESS) {
        throw std::runtime_error("Paho 客户端创建失败");
    }
    MQTTClient_destroy(&client);
    std::cout << "libmodbus=" << libmodbus_version_major << '.' << libmodbus_version_minor
              << '.' << libmodbus_version_micro << "\nSQLite=" << sqlite3_libversion() << '\n';
    for (const auto* info = MQTTClient_getVersionInfo(); info && info->name; ++info) {
        std::cout << "Paho " << info->name << '=' << info->value << '\n';
    }
    std::cout << "依赖自检通过（无设备采集、无 MQTT 连接）\n";
}
} // namespace

int main(int argc, char** argv)
{
    try {
        if (argc == 2 && std::string(argv[1]) == "--version") {
            std::cout << "industrial-gateway " GATEWAY_VERSION "\n";
            return 0;
        }
        if (argc == 5 && std::string(argv[1]) == "--list-alarms" && std::string(argv[3]) == "--limit") {
            const std::string argument(argv[4]);
            if (argument.empty() || argument.find_first_not_of("0123456789") != std::string::npos)
                throw std::invalid_argument("limit必须是1～1000的整数");
            const auto limit = std::stoull(argument);
            std::cout << gateway::query_alarms(gateway::load_config(argv[2]), limit).dump() << '\n';
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "--self-check") {
            self_check();
            return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--check-config") {
            const auto config = gateway::load_config(argv[2]);
            std::cout << "配置有效：" << config.gateway_id << " MQTT=" << config.mqtt_host
                      << ':' << config.mqtt_port << '\n';
            return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--config") {
            return run_gateway(gateway::load_config(argv[2]));
        }
        std::cout << "industrial-gateway " GATEWAY_VERSION "\n"
                  << "用法：gateway --version | --self-check | --check-config <文件> | --config <文件>\n"
                  << "查询：gateway --list-alarms <配置> --limit <1～1000>\n"
                  << "M1 内存上报；M2 持久化补传；M3 本地异常监测。业务界面使用 gateway_gui --config <文件>。\n";
        return argc == 1 || (argc == 2 && std::string(argv[1]) == "--help") ? 0 : 2;
    } catch (const std::exception& error) {
        std::cerr << "错误：" << error.what() << '\n';
        return 1;
    }
}
