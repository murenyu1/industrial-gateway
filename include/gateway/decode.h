#pragma once

#include "gateway/config.h"
#include <cstdint>
#include <optional>

namespace gateway {
int register_count(const std::string& type);
std::optional<double> decode_value(const Point& point, const uint16_t* registers);
} // namespace gateway
