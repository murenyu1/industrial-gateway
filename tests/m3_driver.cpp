#include "gateway/alarm.h"
#include "gateway/store.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>

using namespace gateway;
using Json = nlohmann::json;

namespace {
void require(bool condition, const char* message)
{
    if (!condition) { throw std::runtime_error(message); }
}

Json encode(const std::vector<AlarmEvent>& events)
{
    Json rows = Json::array();
    for (const auto& e : events) {
        rows.push_back({{"alarm_id", e.alarm_id}, {"kind", e.kind},
            {"device_id", e.device_id}, {"point_id", e.point_id},
            {"occurred_at", e.occurred_at}, {"recovered_at", e.recovered_at ? Json(*e.recovered_at) : Json(nullptr)},
            {"trigger_value", e.trigger_value ? Json(*e.trigger_value) : Json(nullptr)}});
    }
    return rows;
}
}

int main(int argc, char** argv)
{
    try {
        if (argc != 4) { throw std::runtime_error("用法：m3_driver <新状态目录> <输出JSON> <配置>"); }
        const std::filesystem::path state(argv[1]);
        require(!std::filesystem::exists(state), "driver状态目录必须为全新目录");
        std::filesystem::create_directories(state);
        auto config = load_config(argv[3]);
        config.storage.path = (state / "events.db").string();
        const auto origin = AlarmTime(std::chrono::milliseconds(100000));
        auto when = [&](int ms) { return origin + std::chrono::milliseconds(ms); };
        AlarmEvaluator engine(config, origin);
        Json trace = Json::array();
        uint64_t sequence = 0;
        auto sample = [&](int ms, std::optional<double> value, std::string quality = "good", bool communication = true) {
            Sample s;
            s.device_id = "device-a"; s.point_id = "float"; s.data_type = "float32";
            s.sequence = ++sequence; s.value = value; s.quality = quality;
            s.device_state = communication ? "online" : "offline";
            s.communication_ok = communication; s.sampled_steady = when(ms);
            s.sampled_at = "2026-11-02T00:00:00.000Z";
            return s;
        };
        auto advance = [&](const Sample& s, int ms, const char* label) {
            auto next = engine.preview(s, when(ms), "2026-11-02T00:00:01.000Z");
            trace.push_back({{"label", label}, {"monotonic_ms", ms}, {"sequence", s.sequence},
                {"input_value", s.value ? Json(*s.value) : Json(nullptr)}, {"quality", s.quality},
                {"events", encode(next.events())}});
            engine = std::move(next);
        };
        advance(sample(0, 3), 0, "high-candidate");
        auto duplicate = sample(500, 3);
        advance(duplicate, 500, "high-half");
        advance(duplicate, 1000, "duplicate-cannot-trigger");
        require(engine.active_events().empty(), "重复样本触发持续越限");
        advance(sample(1000, 3), 1000, "high-activated");
        auto active = engine.active_events();
        require(active.size() == 1 && active[0].kind == "high", "持续上限没有单一激活");
        std::string stable_id = active[0].alarm_id;
        {
            Store store(config.storage, config.gateway_id);
            store.save_alarms(engine.events(), config.alarm.rules_hash);
            require(store.load_active_alarms().size() == 1, "活动状态未持久化");
        }
        // New process-equivalent evaluator with a fresh monotonic epoch. Only
        // committed activity crosses the restart; candidate timers do not.
        AlarmEvaluator restarted(config, when(10000));
        {
            Store store(config.storage, config.gateway_id);
            store.save_alarms({}, config.alarm.rules_hash);
            restarted.restore(store.load_active_alarms());
            require(restarted.active_events().at(0).alarm_id == stable_id, "重启身份变化");
            engine = std::move(restarted);
            advance(sample(10000, 1.25), 10000, "restart-recovery-candidate");
            require(engine.active_events().size() == 1, "停机时间被计入恢复");
            advance(sample(10500, 1.25), 10500, "restart-recovered");
            store.save_alarms(engine.events(), config.alarm.rules_hash);
            require(store.load_active_alarms().empty(), "恢复后仍有活动状态");
            auto rows = store.list_alarms(1000);
            require(rows.size() == 1 && rows[0]["alarm_id"] == stable_id
                    && !rows[0]["recovered_at"].is_null(), "事件恢复配对失败");
            trace.push_back({{"label", "database-after-restart"}, {"rows", rows}});
        }
        AlarmEvaluator stale(config, origin);
        auto stale_next = stale.tick(when(2001), "2026-11-02T00:00:02.001Z");
        require(!stale_next.active_events().empty(), "无采样未产生stale");
        trace.push_back({{"label", "no-samples-stale"}, {"events", encode(stale_next.events())}});
        auto offline = stale_next.tick(when(3000), "2026-11-02T00:00:03.000Z");
        int offline_count = 0;
        for (const auto& event : offline.active_events()) { if (event.kind == "offline") { ++offline_count; } }
        require(offline_count == 2, "每设备离线没有恰好一次");
        trace.push_back({{"label", "no-samples-offline"}, {"events", encode(offline.events())}});
        Json output = {{"status", "PASS"}, {"trace", trace}, {"stable_alarm_id", stable_id}};
        std::ofstream file(argv[2]);
        file << output.dump(2) << '\n';
        require(static_cast<bool>(file), "driver证据写入失败");
        std::cout << "固定输入、重复、真实SQLite重开、重启恢复及无采样时钟验证通过\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
