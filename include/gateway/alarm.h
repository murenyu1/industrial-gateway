#pragma once

#include "gateway/config.h"
#include "gateway/sample.h"
#include <chrono>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace gateway {
using AlarmClock = std::chrono::steady_clock;
using AlarmTime = AlarmClock::time_point;

struct AlarmEvent {
    std::string alarm_id;
    std::string device_id;
    std::string point_id;
    std::string kind;
    std::string occurred_at;
    std::optional<std::string> recovered_at;
    std::optional<double> trigger_value;
    std::optional<double> recovery_value;
    std::string quality;
    std::optional<std::string> recovery_reason;
    std::string rule_hash;
};

// Preview is side-effect free. Commit the resulting event set durably before
// replacing the owner thread's evaluator with the returned next state.
class AlarmEvaluator {
public:
    AlarmEvaluator(const Config& config, AlarmTime started_at = AlarmClock::now());
    std::vector<AlarmEvent> active_events() const;
    void restore(const std::vector<AlarmEvent>& active);
    AlarmEvaluator preview(const Sample& sample, AlarmTime now,
                           const std::string& utc_now) const;
    AlarmEvaluator tick(AlarmTime now, const std::string& utc_now) const;
    const std::vector<AlarmEvent>& events() const { return events_; }
private:
    Config config_;
    AlarmTime started_at_;
    std::vector<AlarmEvent> events_;
    std::map<std::string, Sample> latest_;
    std::map<std::string, AlarmTime> candidates_;
    std::map<std::string, AlarmTime> recoveries_;
    std::map<std::string, uint64_t> sequences_;
    std::map<std::string, AlarmTime> communication_;
};
} // namespace gateway
