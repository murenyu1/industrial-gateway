#include "gateway/config.h"

#include <iostream>
#include <stdexcept>
#include <nlohmann/json.hpp>

int main()
{
    try {
        const nlohmann::json valid = {{"schema_version", 1}, {"gateway_id", "gateway-demo"},
            {"mqtt", {{"host", "127.0.0.1"}, {"port", 18883}}}};
        const auto config = gateway::parse_config(valid.dump());
        if (config.gateway_id != "gateway-demo" || config.mqtt_host != "127.0.0.1"
            || config.mqtt_port != 18883) {
            throw std::runtime_error("有效配置解析不一致");
        }
        int rejected = 0;
        auto reject = [&](const std::string& text) {
            try { (void)gateway::parse_config(text); }
            catch (const std::exception&) { ++rejected; return; }
            throw std::runtime_error("错误配置被接受：" + text);
        };
        for (const auto& port : nlohmann::json::array({0, 65536, -1, 1.5, "18883", true, nullptr})) {
            auto invalid = valid;
            invalid["mqtt"]["port"] = port;
            reject(invalid.dump());
        }
        for (const auto& host : {"", "tcp://localhost", "localhost:1883", "bad host"}) {
            auto invalid = valid;
            invalid["mqtt"]["host"] = host;
            reject(invalid.dump());
        }
        for (const auto& version : nlohmann::json::array({0, 2, "1", true, 1.0})) {
            auto invalid = valid;
            invalid["schema_version"] = version;
            reject(invalid.dump());
        }
        auto invalid = valid;
        invalid.erase("mqtt"); reject(invalid.dump());
        invalid = valid; invalid["typo"] = 1; reject(invalid.dump());
        invalid = valid; invalid["gateway_id"] = ""; reject(invalid.dump());
        reject("{"); reject("[]"); reject(std::string(1024 * 1024 + 1, ' '));
        reject(R"({"schema_version":1,"gateway_id":"a","mqtt":{"host":"localhost","port":1,"port":2}})");
        for (const int port : {1, 65535}) {
            auto boundary = valid; boundary["mqtt"]["port"] = port;
            if (gateway::parse_config(boundary.dump()).mqtt_port != port) {
                throw std::runtime_error("合法端口边界不一致");
            }
        }
        try { (void)gateway::load_config("/nonexistent-industrial-gateway-m0.json"); }
        catch (const std::exception&) { ++rejected; }
        if (rejected != 24) { throw std::runtime_error("拒绝用例数量不符"); }
        nlohmann::json m1 = {{"schema_version", 2}, {"gateway_id", "gateway-demo"},
            {"mqtt", {{"host", "127.0.0.1"}, {"port", 18883}}}, {"queue_capacity", 4},
            {"devices", nlohmann::json::array({{{"id", "dev"}, {"host", "127.0.0.1"},
                {"port", 15020}, {"slave", 1}, {"period_ms", 200},
                {"points", nlohmann::json::array({{{"id", "p"}, {"address", 0},
                    {"type", "uint32"}, {"order", "ABCD"}, {"scale", 1}}})}}})}};
        if (gateway::parse_config(m1.dump()).devices[0].points[0].type != "uint32") {
            throw std::runtime_error("版本2配置解析错误");
        }
        for (const auto& capacity : nlohmann::json::array({0, 65537, true, 1.5, "4"})) {
            auto bad = m1; bad["queue_capacity"] = capacity; reject(bad.dump());
        }
        for (const auto& address : nlohmann::json::array({-1, 65535, 65536, 0.5, true})) {
            auto bad = m1; bad["devices"][0]["points"][0]["address"] = address; reject(bad.dump());
        }
        for (const auto& order : {"AB", "AAAA", "DCAB", "abcd"}) {
            auto bad = m1; bad["devices"][0]["points"][0]["order"] = order; reject(bad.dump());
        }
        for (const auto& type : {"int64", "string", ""}) {
            auto bad = m1; bad["devices"][0]["points"][0]["type"] = type; reject(bad.dump());
        }
        for (const auto& host : {"localhost", "999.1.1.1", "127.0.0.1:15020"}) {
            auto bad = m1; bad["devices"][0]["host"] = host; reject(bad.dump());
        }
        for (const int slave : {0, 248}) {
            auto bad = m1; bad["devices"][0]["slave"] = slave; reject(bad.dump());
        }
        for (const int period : {99, 60001}) {
            auto bad = m1; bad["devices"][0]["period_ms"] = period; reject(bad.dump());
        }
        auto bad = m1; bad["devices"].push_back(bad["devices"][0]); reject(bad.dump());
        bad = m1; bad["devices"][0]["points"].push_back(bad["devices"][0]["points"][0]); reject(bad.dump());
        bad = m1; bad["devices"][0]["points"][0]["scale"] = "1"; reject(bad.dump());
        bad = m1; bad["devices"][0]["points"][0]["unexpected"] = 0; reject(bad.dump());
        bad = m1; bad["devices"] = nlohmann::json::array(); reject(bad.dump());
        bad = m1; bad["devices"][0]["points"] = nlohmann::json::array(); reject(bad.dump());
        auto m2 = m1;
        m2["schema_version"] = 3;
        m2["storage"] = {{"path", "/tmp/m2-config-test.db"}, {"max_pending", 50000},
            {"max_history", 100000}, {"history_days", 7}, {"max_bytes", 268435456}, {"busy_timeout_ms", 200}};
        if (gateway::parse_config(m2.dump()).storage.path != "/tmp/m2-config-test.db") {
            throw std::runtime_error("版本3存储配置解析不一致");
        }
        for (const auto& path : {"relative.db", "/", "//host/db", "/tmp/../db", "/tmp/.",
                "/tmp/..", "/tmp//db", "/mnt/d/db", "C:\\data.db"}) {
            auto bad2 = m2; bad2["storage"]["path"] = path; reject(bad2.dump());
        }
        auto bad2 = m2; bad2["storage"]["path"] = std::string("/tmp/a\0db", 9); reject(bad2.dump());
        for (const auto& key : {"max_pending", "max_history", "history_days", "max_bytes", "busy_timeout_ms"}) {
            for (const auto& value : nlohmann::json::array({0, -1, true, 1.5, "100", nullptr})) {
                bad2 = m2; bad2["storage"][key] = value; reject(bad2.dump());
            }
        }
        bad2 = m2; bad2["storage"]["busy_timeout_ms"] = 201; reject(bad2.dump());
        bad2 = m2; bad2["storage"].erase("max_bytes"); reject(bad2.dump());
        bad2 = m2; bad2["storage"]["unknown"] = 1; reject(bad2.dump());
        auto m3 = m2;
        m3["schema_version"] = 4;
        m3["devices"][0]["points"].push_back({{"id", "float"}, {"address", 6},
            {"type", "float32"}, {"order", "ABCD"}, {"scale", 0.1}});
        m3["alarm"] = {{"hold_ms", 1000}, {"recover_ms", 500}, {"quality_hold_ms", 1000},
            {"quality_recover_ms", 500}, {"stale_ms", 2000}, {"offline_ms", 3000},
            {"online_hold_ms", 500}, {"rules", {{{"device_id", "dev"}, {"point_id", "float"},
                {"low", 0}, {"low_recover", 0.5}, {"high_recover", 1.5}, {"high", 2}}}}};
        const auto parsed_m3 = gateway::parse_config(m3.dump());
        if (!parsed_m3.alarm.enabled || parsed_m3.alarm.rules.size() != 1
            || parsed_m3.alarm.rules_hash.empty()) throw std::runtime_error("M3 告警配置解析或规则摘要失败");
        auto reordered = m3;
        reordered["alarm"]["rules"][0] = {{"device_id", "dev"}, {"point_id", "float"},
            {"high", 2}, {"high_recover", 1.5}, {"low_recover", 0.5}, {"low", 0}};
        if (gateway::parse_config(reordered.dump()).alarm.rules_hash != parsed_m3.alarm.rules_hash)
            throw std::runtime_error("规则键顺序改变了规范摘要");
        auto changed_timer = m3;
        changed_timer["alarm"]["hold_ms"] = 1500;
        if (gateway::parse_config(changed_timer.dump()).alarm.rules_hash == parsed_m3.alarm.rules_hash)
            throw std::runtime_error("持续时间变化未改变规则摘要");
        for (const auto* field : {"hold_ms", "recover_ms", "quality_hold_ms", "quality_recover_ms",
                                  "stale_ms", "offline_ms", "online_hold_ms"}) {
            for (const auto& invalid_time : nlohmann::json::array({-1, 600001, true, 1.5, "1000", nullptr})) {
                auto bad = m3; bad["alarm"][field] = invalid_time; reject(bad.dump());
            }
            auto upper = m3;
            upper["alarm"]["stale_ms"] = 600000;
            upper["alarm"]["offline_ms"] = 600000;
            upper["alarm"][field] = 600000;
            (void)gateway::parse_config(upper.dump());
            auto zero = m3; zero["alarm"][field] = 0;
            if (std::string(field) == "stale_ms" || std::string(field) == "offline_ms") reject(zero.dump());
            else (void)gateway::parse_config(zero.dump());
        }
        for (const auto& threshold : nlohmann::json::array({-1, 0.5, 1.5, "NaN", true})) {
            auto invalid_m3 = m3; invalid_m3["alarm"]["rules"][0]["high"] = threshold; reject(invalid_m3.dump());
        }
        auto invalid_m3 = m3; invalid_m3["alarm"]["rules"][0]["low_recover"] = -1; reject(invalid_m3.dump());
        invalid_m3 = m3; invalid_m3["alarm"]["rules"][0]["point_id"] = "missing"; reject(invalid_m3.dump());
        invalid_m3 = m3; invalid_m3["alarm"]["rules"].push_back(invalid_m3["alarm"]["rules"][0]); reject(invalid_m3.dump());
        invalid_m3 = m3; invalid_m3["alarm"]["extra"] = 1; reject(invalid_m3.dump());
        invalid_m3 = m3; invalid_m3["alarm"].erase("hold_ms"); reject(invalid_m3.dump());
        invalid_m3 = m3; invalid_m3["alarm"]["stale_ms"] = 199; reject(invalid_m3.dump());
        invalid_m3 = m3; invalid_m3["alarm"]["offline_ms"] = 1000; reject(invalid_m3.dump());
        if (!gateway::parse_config(m2.dump()).alarm.rules.empty()) throw std::runtime_error("M2配置意外启用了告警");
        std::cout << "配置测试通过：有效字段、合法边界及 " << rejected << " 个拒绝场景\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
