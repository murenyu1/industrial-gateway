#pragma once

#include <cstdint>
#include <chrono>
#include <optional>
#include <string>

namespace gateway {
struct Sample {
    std::string device_id;
    std::string point_id;
    std::string data_type;
    uint64_t sequence = 0;
    std::string sampled_at;
    std::optional<double> value;
    std::string quality;
    std::string device_state;
    std::chrono::steady_clock::time_point sampled_steady{};
    bool communication_ok = false;
};
} // namespace gateway
