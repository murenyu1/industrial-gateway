#include "gateway/alarm.h"
#include <QUuid>
#include <algorithm>
#include <cmath>
#include <stdexcept>

namespace gateway {
namespace {
std::string key(const std::string& device, const std::string& point = {}) { return device + '/' + point; }
void discard_recovered(std::vector<AlarmEvent>& events)
{
    events.erase(std::remove_if(events.begin(), events.end(), [](const auto& e) { return e.recovered_at.has_value(); }), events.end());
}
AlarmEvent* find(std::vector<AlarmEvent>& events, const std::string& device, const std::string& point, const std::string& kind)
{
    for (auto& e : events) if (!e.recovered_at && e.device_id == device && e.point_id == point && e.kind == kind) return &e;
    return nullptr;
}
void open(std::vector<AlarmEvent>& events, const Config& config, const std::string& device,
          const std::string& point, const std::string& kind, const std::string& utc,
          const std::optional<double>& value, const std::string& quality)
{
    if (!find(events, device, point, kind)) events.push_back({QUuid::createUuid().toString(QUuid::WithoutBraces).toStdString(),
        device, point, kind, utc, std::nullopt, value, std::nullopt, quality, std::nullopt, config.alarm.rules_hash});
}
void recover(AlarmEvent* e, const std::string& utc, const std::optional<double>& value, const char* reason)
{
    if (e) { e->recovered_at = utc; e->recovery_value = value; e->recovery_reason = reason; }
}
bool elapsed(std::map<std::string, AlarmTime>& timers, const std::string& id, bool condition, AlarmTime at, int hold)
{
    if (!condition) { timers.erase(id); return false; }
    const auto begin = timers.emplace(id, at).first->second;
    return at >= begin && at - begin >= std::chrono::milliseconds(hold);
}
}
AlarmEvaluator::AlarmEvaluator(const Config& config, AlarmTime started_at) : config_(config), started_at_(started_at) {}
std::vector<AlarmEvent> AlarmEvaluator::active_events() const
{
    std::vector<AlarmEvent> rows;
    for (const auto& e : events_) if (!e.recovered_at) rows.push_back(e);
    return rows;
}
void AlarmEvaluator::restore(const std::vector<AlarmEvent>& active)
{
    events_.clear(); candidates_.clear(); recoveries_.clear(); sequences_.clear(); latest_.clear(); communication_.clear();
    for (const auto& e : active) {
        if (e.rule_hash != config_.alarm.rules_hash || e.recovered_at) throw std::runtime_error("活动告警摘要或状态无效");
        if (find(events_, e.device_id, e.point_id, e.kind)) throw std::runtime_error("活动告警重复");
        events_.push_back(e);
    }
}
AlarmEvaluator AlarmEvaluator::preview(const Sample& sample, AlarmTime now, const std::string& utc) const
{
    AlarmEvaluator next = *this;
    discard_recovered(next.events_);
    if (!config_.alarm.enabled) return next;
    const auto k = key(sample.device_id, sample.point_id);
    const auto previous = next.latest_.find(k);
    const auto seq = next.sequences_.find(k);
    if (sample.sampled_steady > now || sample.sampled_steady < started_at_
        || (seq != next.sequences_.end() && sample.sequence <= seq->second)
        || (previous != next.latest_.end() && sample.sampled_steady < previous->second.sampled_steady)) return next;
    const bool gap = previous != next.latest_.end()
        && sample.sampled_steady - previous->second.sampled_steady > std::chrono::milliseconds(config_.alarm.stale_ms);
    next.sequences_[k] = sample.sequence;
    next.latest_[k] = sample;
    const auto at = sample.sampled_steady;
    if (gap) {
        for (const auto* kind : {"high", "low", "quality"}) {
            next.candidates_.erase(k + '/' + kind); next.recoveries_.erase(k + '/' + kind);
        }
    }
    const bool fresh = now - at <= std::chrono::milliseconds(config_.alarm.stale_ms);
    const bool good = fresh && sample.quality == "good" && sample.value && std::isfinite(*sample.value);
    const auto offkey = key(sample.device_id) + "/offline";
    if (sample.communication_ok && fresh) {
        auto old = next.communication_.find(sample.device_id);
        if (old == next.communication_.end() || at > old->second) next.communication_[sample.device_id] = at;
        if (find(next.events_, sample.device_id, "", "offline")
            && elapsed(next.recoveries_, offkey, true, at, config_.alarm.online_hold_ms)) {
            recover(find(next.events_, sample.device_id, "", "offline"), utc, std::nullopt, "communication_restored");
            next.recoveries_.erase(offkey);
        }
    } else { next.recoveries_.erase(offkey); }
    for (const auto& rule : config_.alarm.rules) {
        if (rule.device_id != sample.device_id || rule.point_id != sample.point_id) continue;
        if (fresh) recover(find(next.events_, sample.device_id, sample.point_id, "stale"), utc, std::nullopt, "fresh_sample");
        for (const auto& kind : {std::string("high"), std::string("low")}) {
            const auto id = k + '/' + kind;
            const bool active = find(next.events_, sample.device_id, sample.point_id, kind);
            const bool trigger = good && (kind == "high" ? *sample.value > rule.high : *sample.value < rule.low);
            const bool restore = good && (kind == "high" ? *sample.value <= rule.high_recover : *sample.value >= rule.low_recover);
            if (!active) {
                next.recoveries_.erase(id);
                if (elapsed(next.candidates_, id, trigger, at, config_.alarm.hold_ms)) {
                    open(next.events_, config_, sample.device_id, sample.point_id, kind, utc, sample.value, sample.quality);
                    next.candidates_.erase(id);
                }
            } else {
                next.candidates_.erase(id);
                if (elapsed(next.recoveries_, id, restore, at, config_.alarm.recover_ms)) {
                    recover(find(next.events_, sample.device_id, sample.point_id, kind), utc, sample.value, "threshold_recovered");
                    next.recoveries_.erase(id);
                }
            }
        }
        const auto qkey = k + "/quality";
        const bool bad_response = fresh && sample.communication_ok && !good;
        if (!find(next.events_, sample.device_id, sample.point_id, "quality")) {
            next.recoveries_.erase(qkey);
            if (elapsed(next.candidates_, qkey, bad_response, at, config_.alarm.quality_hold_ms)) {
                open(next.events_, config_, sample.device_id, sample.point_id, "quality", utc, std::nullopt, sample.quality);
                next.candidates_.erase(qkey);
            }
        } else {
            next.candidates_.erase(qkey);
            if (elapsed(next.recoveries_, qkey, good && sample.communication_ok, at, config_.alarm.quality_recover_ms)) {
                recover(find(next.events_, sample.device_id, sample.point_id, "quality"), utc, sample.value, "quality_restored");
                next.recoveries_.erase(qkey);
            }
        }
    }
    return next;
}
AlarmEvaluator AlarmEvaluator::tick(AlarmTime now, const std::string& utc) const
{
    AlarmEvaluator next = *this;
    discard_recovered(next.events_);
    if (!config_.alarm.enabled) return next;
    for (const auto& device : config_.devices) {
        const auto last = next.communication_.find(device.id);
        const auto since = last == next.communication_.end() ? next.started_at_ : last->second;
        if (now - since >= std::chrono::milliseconds(config_.alarm.offline_ms)) {
            open(next.events_, config_, device.id, "", "offline", utc, std::nullopt, "offline");
            next.recoveries_.erase(key(device.id) + "/offline");
        }
    }
    for (const auto& rule : config_.alarm.rules) {
        const auto k = key(rule.device_id, rule.point_id);
        const auto last = next.latest_.find(k);
        const auto since = last == next.latest_.end() ? next.started_at_ : last->second.sampled_steady;
        if (now - since > std::chrono::milliseconds(config_.alarm.stale_ms)) {
            open(next.events_, config_, rule.device_id, rule.point_id, "stale", utc, std::nullopt, "stale");
            for (const auto* kind : {"high", "low", "quality"}) {
                next.candidates_.erase(k + '/' + kind); next.recoveries_.erase(k + '/' + kind);
            }
        }
    }
    return next;
}
} // namespace gateway
