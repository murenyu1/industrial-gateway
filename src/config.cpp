#include "gateway/config.h"
#include "gateway/decode.h"

#include <arpa/inet.h>
#include <cmath>
#include <algorithm>
#include <fstream>
#include <iterator>
#include <regex>
#include <set>
#include <tuple>
#include <stdexcept>
#include <vector>
#include <nlohmann/json.hpp>
#include <QCryptographicHash>

namespace gateway {
namespace {
using Json = nlohmann::json;

void check_keys(const Json& value, std::initializer_list<const char*> keys)
{
    if (!value.is_object() || value.size() != keys.size()) {
        throw std::runtime_error("配置字段缺失、未知或对象类型错误");
    }
    for (const auto* key : keys) {
        if (!value.contains(key)) {
            throw std::runtime_error(std::string("缺少配置字段：") + key);
        }
    }
}

int integer(const Json& value, int minimum, int maximum, const char* name)
{
    if (!value.is_number_integer() || value < minimum || value > maximum) {
        throw std::runtime_error(std::string(name) + " 整数范围错误");
    }
    return value.get<int>();
}

std::string identifier(const Json& value)
{
    if (!value.is_string() || !std::regex_match(value.get<std::string>(),
            std::regex("[A-Za-z0-9_-]{1,64}"))) {
        throw std::runtime_error("标识仅支持 1～64 位字母、数字、下划线或连字符");
    }
    return value.get<std::string>();
}

std::string ipv4(const Json& value)
{
    in_addr address{};
    if (!value.is_string() || value.get<std::string>().find('\0') != std::string::npos
        || inet_pton(AF_INET, value.get_ref<const std::string&>().c_str(), &address) != 1) {
        throw std::runtime_error("采集运行仅支持合法 IPv4 数值地址，避免 DNS 无界等待");
    }
    return value.get<std::string>();
}
} // namespace

Config parse_config(const std::string& text)
{
    if (text.size() > 1024 * 1024) {
        throw std::runtime_error("配置文件超过 1 MiB");
    }
    // Duplicate keys must not silently overwrite a previous value.
    std::vector<std::set<std::string>> object_keys;
    auto document = Json::parse(text, [&](int depth, Json::parse_event_t event, Json& parsed) {
        if (depth > 32) { throw std::runtime_error("配置嵌套深度超过 32"); }
        if (event == Json::parse_event_t::object_start) {
            object_keys.emplace_back();
        } else if (event == Json::parse_event_t::key) {
            const auto& key = parsed.get_ref<const std::string&>();
            if (key.empty() || !object_keys.back().insert(key).second) {
                throw std::runtime_error("配置字段名为空或重复");
            }
        } else if (event == Json::parse_event_t::object_end) {
            object_keys.pop_back();
        }
        return true;
    });
    if (!document.is_object() || !document.contains("schema_version")) {
        throw std::runtime_error("配置必须包含 schema_version");
    }
    const int version = integer(document["schema_version"], 1, 4, "schema_version");
    if (version == 1) { check_keys(document, {"schema_version", "gateway_id", "mqtt"}); }
    else if (version == 2) { check_keys(document, {"schema_version", "gateway_id", "mqtt", "queue_capacity", "devices"}); }
    else if (version == 3) { check_keys(document, {"schema_version", "gateway_id", "mqtt", "queue_capacity", "devices", "storage"}); }
    else { check_keys(document, {"schema_version", "gateway_id", "mqtt", "queue_capacity", "devices", "storage", "alarm"}); }
    const auto id = identifier(document["gateway_id"]);
    const auto& mqtt = document["mqtt"];
    check_keys(mqtt, {"host", "port"});
    if (!mqtt["host"].is_string()) {
        throw std::runtime_error("mqtt.host 必须为字符串");
    }
    const auto host = mqtt["host"].get<std::string>();
    if (host.size() > 253 || !std::regex_match(host, std::regex("[A-Za-z0-9][A-Za-z0-9.-]*"))) {
        throw std::runtime_error("mqtt.host 必须为不含协议、端口及空白的 IPv4 或主机名");
    }
    if (!mqtt["port"].is_number_integer() || mqtt["port"] < 1 || mqtt["port"] > 65535) {
        throw std::runtime_error("mqtt.port 必须为 1～65535 的整数");
    }
    Config result{id, host, mqtt["port"].get<int>(), 1, 1024, {}, {}, {}};
    result.schema_version = version;
    if (version == 1) { return result; }
    result.mqtt_host = ipv4(mqtt["host"]);
    result.queue_capacity = integer(document["queue_capacity"], 1, 65536, "queue_capacity");
    if (version >= 3) {
        const auto& storage = document["storage"];
        check_keys(storage, {"path", "max_pending", "max_history", "history_days", "max_bytes", "busy_timeout_ms"});
        if (!storage["path"].is_string()) { throw std::runtime_error("storage.path 必须为 Linux 绝对路径"); }
        const auto path = storage["path"].get<std::string>();
        if (path.size() < 2 || path.size() > 4096 || path.front() != '/' || path.back() == '/'
            || path.find('\0') != std::string::npos || path.find('\\') != std::string::npos
            || path.find("//") != std::string::npos || path.find("/../") != std::string::npos
            || path.find("/./") != std::string::npos || path.substr(path.size() - 2) == "/."
            || (path.size() >= 3 && path.substr(path.size() - 3) == "/..")
            || path.rfind("/mnt/", 0) == 0) {
            throw std::runtime_error("storage.path 需要无路径跳转的 Linux 本地绝对文件路径，不能使用 /mnt 或网络路径");
        }
        result.storage.path = path;
        result.storage.max_pending = integer(storage["max_pending"], 1, 1000000, "storage.max_pending");
        result.storage.max_history = integer(storage["max_history"], 1, 1000000, "storage.max_history");
        result.storage.history_days = integer(storage["history_days"], 1, 3650, "storage.history_days");
        result.storage.max_bytes = integer(storage["max_bytes"], 65536, 1073741824, "storage.max_bytes");
        result.storage.busy_timeout_ms = integer(storage["busy_timeout_ms"], 1, 200, "storage.busy_timeout_ms");
    }
    const auto& devices = document["devices"];
    if (!devices.is_array() || devices.empty() || devices.size() > 16) {
        throw std::runtime_error("devices 必须为 1～16 台设备数组");
    }
    std::set<std::string> device_ids;
    std::set<std::string> endpoints;
    for (const auto& item : devices) {
        check_keys(item, {"id", "host", "port", "slave", "period_ms", "points"});
        Device device;
        device.id = identifier(item["id"]);
        device.host = ipv4(item["host"]);
        device.port = integer(item["port"], 1, 65535, "device.port");
        device.slave = integer(item["slave"], 1, 247, "device.slave");
        device.period_ms = integer(item["period_ms"], 100, 60000, "device.period_ms");
        const auto endpoint = device.host + ':' + std::to_string(device.port) + ':' + std::to_string(device.slave);
        if (!device_ids.insert(device.id).second || !endpoints.insert(endpoint).second) {
            throw std::runtime_error("设备标识或地址/端口/从站组合重复");
        }
        const auto& points = item["points"];
        if (!points.is_array() || points.empty() || points.size() > 64) {
            throw std::runtime_error("points 必须为 1～64 个点位数组");
        }
        std::set<std::string> point_ids;
        for (const auto& field : points) {
            check_keys(field, {"id", "address", "type", "order", "scale"});
            Point point;
            point.id = identifier(field["id"]);
            if (!point_ids.insert(point.id).second) { throw std::runtime_error("点位标识重复"); }
            point.address = integer(field["address"], 0, 65535, "point.address");
            if (!field["type"].is_string() || !field["order"].is_string()
                || !field["scale"].is_number()) { throw std::runtime_error("点位类型/字序/倍率格式错误"); }
            point.type = field["type"].get<std::string>();
            point.order = field["order"].get<std::string>();
            point.scale = field["scale"].get<double>();
            const int count = register_count(point.type);
            if (point.address > 65536 - count || !std::isfinite(point.scale)) {
                throw std::runtime_error("寄存器范围越界或倍率非有限数");
            }
            const uint16_t dummy[2]{};
            (void)decode_value(point, dummy);
            device.points.push_back(point);
        }
        result.devices.push_back(std::move(device));
    }
    if (version == 4) {
        const auto& alarm = document["alarm"];
        check_keys(alarm, {"hold_ms", "recover_ms", "quality_hold_ms", "quality_recover_ms",
            "stale_ms", "offline_ms", "online_hold_ms", "rules"});
        auto duration = [&](const char* name, int minimum) {
            return integer(alarm[name], minimum, 600000, name);
        };
        result.alarm.enabled = true;
        result.alarm.hold_ms = duration("hold_ms", 0);
        result.alarm.recover_ms = duration("recover_ms", 0);
        result.alarm.quality_hold_ms = duration("quality_hold_ms", 0);
        result.alarm.quality_recover_ms = duration("quality_recover_ms", 0);
        result.alarm.stale_ms = duration("stale_ms", 1);
        result.alarm.offline_ms = duration("offline_ms", 1);
        result.alarm.online_hold_ms = duration("online_hold_ms", 0);
        if (!alarm["rules"].is_array() || alarm["rules"].empty() || alarm["rules"].size() > 1024)
            throw std::runtime_error("alarm.rules 必须为 1～1024 条规则");
        std::set<std::string> known;
        for (const auto& d : result.devices) for (const auto& p : d.points) known.insert(d.id + '/' + p.id);
        std::set<std::string> unique;
        Json canonical = Json::array();
        for (const auto& rule : alarm["rules"]) {
            check_keys(rule, {"device_id", "point_id", "low", "low_recover", "high_recover", "high"});
            AlarmRule parsed;
            parsed.device_id = identifier(rule["device_id"]);
            parsed.point_id = identifier(rule["point_id"]);
            const auto k = parsed.device_id + '/' + parsed.point_id;
            if (!known.count(k) || !unique.insert(k).second) throw std::runtime_error("告警规则点位未知或重复");
            for (const auto* field : {"low", "low_recover", "high_recover", "high"})
                if (!rule[field].is_number() || !std::isfinite(rule[field].get<double>()))
                    throw std::runtime_error("告警阈值必须为有限数字");
            parsed.low = rule["low"].get<double>();
            parsed.low_recover = rule["low_recover"].get<double>();
            parsed.high_recover = rule["high_recover"].get<double>();
            parsed.high = rule["high"].get<double>();
            if (!(parsed.low < parsed.low_recover && parsed.low_recover <= parsed.high_recover
                && parsed.high_recover < parsed.high)) throw std::runtime_error("告警阈值顺序无效");
            canonical.push_back({{"device_id", parsed.device_id}, {"point_id", parsed.point_id},
                {"low", parsed.low}, {"low_recover", parsed.low_recover},
                {"high_recover", parsed.high_recover}, {"high", parsed.high}});
            result.alarm.rules.push_back(parsed);
        }
        std::sort(result.alarm.rules.begin(), result.alarm.rules.end(), [](const auto& a, const auto& b) {
            return std::tie(a.device_id, a.point_id) < std::tie(b.device_id, b.point_id);
        });
        // Bind the full rule semantics, including all timers and device periods.
        canonical = Json::array();
        for (const auto& rule : result.alarm.rules) canonical.push_back({{"device_id", rule.device_id},
            {"point_id", rule.point_id}, {"low", rule.low}, {"low_recover", rule.low_recover},
            {"high_recover", rule.high_recover}, {"high", rule.high}});
        Json periods = Json::object();
        for (const auto& device : result.devices) periods[device.id] = device.period_ms;
        const Json semantics = {{"rules", canonical}, {"periods", periods},
            {"hold_ms", result.alarm.hold_ms}, {"recover_ms", result.alarm.recover_ms},
            {"quality_hold_ms", result.alarm.quality_hold_ms}, {"quality_recover_ms", result.alarm.quality_recover_ms},
            {"stale_ms", result.alarm.stale_ms}, {"offline_ms", result.alarm.offline_ms},
            {"online_hold_ms", result.alarm.online_hold_ms}};
        const auto bytes = QByteArray::fromStdString(semantics.dump());
        result.alarm.rules_hash = QCryptographicHash::hash(bytes, QCryptographicHash::Sha256).toHex().toStdString();
        for (const auto& d : result.devices) {
            const int period = d.period_ms;
            int longest_stale = result.alarm.stale_ms;
            if (result.alarm.stale_ms < period * 2) throw std::runtime_error("stale_ms 必须至少为设备周期两倍");
            if (result.alarm.offline_ms < longest_stale) throw std::runtime_error("offline_ms 不得小于点位 stale_ms");
        }
    }
    return result;
}

Config load_config(const std::string& path)
{
    std::ifstream input(path, std::ios::binary | std::ios::ate);
    if (!input) {
        throw std::runtime_error("无法打开配置文件");
    }
    const auto size = input.tellg();
    if (size < 0 || size > 1024 * 1024) {
        throw std::runtime_error("无法读取配置大小或配置超过 1 MiB");
    }
    input.seekg(0);
    std::string text(static_cast<std::size_t>(size), '\0');
    if (!input.read(text.data(), static_cast<std::streamsize>(text.size()))) {
        throw std::runtime_error("读取配置文件失败");
    }
    return parse_config(text);
}
} // namespace gateway
