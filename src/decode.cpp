#include "gateway/decode.h"

#include <cmath>
#include <cstring>
#include <stdexcept>

namespace gateway {
int register_count(const std::string& type)
{
    if (type == "uint16" || type == "int16") { return 1; }
    if (type == "uint32" || type == "int32" || type == "float32") { return 2; }
    throw std::invalid_argument("不支持的点位类型：" + type);
}

std::optional<double> decode_value(const Point& point, const uint16_t* registers)
{
    const int count = register_count(point.type);
    const std::string canonical = count == 1 ? "AB" : "ABCD";
    const bool valid = count == 1 ? (point.order == "AB" || point.order == "BA")
        : (point.order == "ABCD" || point.order == "BADC"
            || point.order == "CDAB" || point.order == "DCBA");
    if (!valid) { throw std::invalid_argument("类型与字节/字序不匹配"); }
    uint8_t bytes[4]{};
    for (int i = 0; i < count * 2; ++i) {
        bytes[i] = static_cast<uint8_t>(registers[i / 2] >> (i % 2 == 0 ? 8 : 0));
    }
    uint32_t bits = 0;
    for (char letter : canonical) {
        bits = (bits << 8) | bytes[point.order.find(letter)];
    }
    double value;
    if (point.type == "int16") {
        value = bits >= 0x8000U ? static_cast<double>(bits) - 65536.0 : bits;
    } else if (point.type == "int32") {
        value = bits >= 0x80000000U ? static_cast<double>(bits) - 4294967296.0 : bits;
    } else if (point.type == "float32") {
        static_assert(sizeof(float) == sizeof(uint32_t), "需要32位float");
        float decoded;
        std::memcpy(&decoded, &bits, sizeof(decoded));
        value = decoded;
    } else {
        value = bits;
    }
    value *= point.scale;
    return std::isfinite(value) ? std::optional<double>(value) : std::nullopt;
}
} // namespace gateway
