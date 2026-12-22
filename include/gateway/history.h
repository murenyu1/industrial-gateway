#pragma once

#include "gateway/config.h"
#include <atomic>
#include <cstdint>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>

namespace gateway {
enum class HistoryKind { Telemetry, Alarms };

struct HistoryFilter {
    HistoryKind kind = HistoryKind::Telemetry;
    std::string device_id;
    std::string point_id;
    std::string start_utc;
    std::string end_utc;
    std::optional<bool> active;
    int64_t after_id = 0;
    int64_t upper_id = 0; // zero freezes the current maximum ID on the first page
    std::size_t limit = 100;
};

struct HistoryPage {
    nlohmann::json rows = nlohmann::json::array();
    int64_t upper_id = 0;
    int64_t next_id = 0;
    bool has_more = false;
};

// Opens an independent read-only connection and never creates/migrates the DB.
// Cancellation is polled by SQLite; each query is limited to two seconds.
int64_t history_upper_id(const Config& config, HistoryKind kind,
                         const std::shared_ptr<std::atomic_bool>& cancelled = {});
HistoryPage query_history(const Config& config, const HistoryFilter& filter,
                          const std::shared_ptr<std::atomic_bool>& cancelled = {});
} // namespace gateway
