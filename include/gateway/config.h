#pragma once

#include <string>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace gateway {

struct Point {
    std::string id;
    int address;
    std::string type;
    std::string order;
    double scale;
};

struct Device {
    std::string id;
    std::string host;
    int port;
    int slave;
    int period_ms;
    std::vector<Point> points;
};

struct AlarmRule {
    std::string device_id;
    std::string point_id;
    double low;
    double low_recover;
    double high_recover;
    double high;
};

struct AlarmConfig {
    bool enabled = false;
    int hold_ms = 0;
    int recover_ms = 0;
    int quality_hold_ms = 0;
    int quality_recover_ms = 0;
    int stale_ms = 0;
    int offline_ms = 0;
    int online_hold_ms = 0;
    std::vector<AlarmRule> rules;
    std::string rules_hash;
};

struct StorageConfig {
    std::string path;
    std::size_t max_pending = 50000;
    std::size_t max_history = 100000;
    int history_days = 7;
    uint64_t max_bytes = 268435456;
    int busy_timeout_ms = 200;
};

struct Config {
    std::string gateway_id;
    std::string mqtt_host;
    int mqtt_port;
    int schema_version = 1;
    std::size_t queue_capacity = 1024;
    std::vector<Device> devices;
    StorageConfig storage;
    AlarmConfig alarm;
};

Config parse_config(const std::string& text);
Config load_config(const std::string& path);

} // namespace gateway
