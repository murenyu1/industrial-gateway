#include "gateway/decode.h"
#include "gateway/publisher.h"

#include <cmath>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <nlohmann/json.hpp>

namespace {
void check(const std::string& type, const std::string& order, uint16_t high, uint16_t low,
           double expected, double scale = 1)
{
    const uint16_t words[] = {high, low};
    const auto value = gateway::decode_value({"p", 0, type, order, scale}, words);
    if (!value || std::abs(*value - expected) > std::max(1e-6, std::abs(expected) * 1e-7)) {
        throw std::runtime_error("转换错误：" + type + '/' + order);
    }
}
}

int main()
{
    try {
        check("uint16", "AB", 65535, 0, 65535);
        check("uint16", "BA", 0x3412, 0, 0x1234);
        check("int16", "AB", 0x8000, 0, -32768);
        check("int16", "AB", 0x7fff, 0, 32767);
        check("int16", "BA", 0x2efb, 0, -1234);
        check("uint32", "ABCD", 0x1234, 0x5678, 305419896);
        check("uint32", "BADC", 0x3412, 0x7856, 305419896);
        check("uint32", "CDAB", 0x5678, 0x1234, 305419896);
        check("uint32", "DCBA", 0x7856, 0x3412, 305419896);
        check("uint32", "ABCD", 0xffff, 0xffff, 4294967295.0);
        check("int32", "ABCD", 0x8000, 0, -2147483648.0);
        check("int32", "ABCD", 0x7fff, 0xffff, 2147483647.0);
        check("int32", "ABCD", 0xfffe, 0x1dc0, -123456);
        check("int32", "BADC", 0xfeff, 0xc01d, -123456);
        check("int32", "CDAB", 0x1dc0, 0xfffe, -123456);
        check("int32", "DCBA", 0xc01d, 0xfeff, -123456);
        check("float32", "ABCD", 0x4148, 0, 1.25, 0.1);
        check("float32", "BADC", 0x4841, 0, 12.5);
        check("float32", "CDAB", 0, 0x4148, 12.5);
        check("float32", "DCBA", 0, 0x4841, 12.5);
        const gateway::Point point{"p", 0, "float32", "ABCD", 1};
        for (const uint16_t high : {0x7fc0, 0x7f80, 0xff80}) {
            const uint16_t words[] = {high, 0};
            if (gateway::decode_value(point, words)) { throw std::runtime_error("非有限浮点未拒绝"); }
        }
        const uint16_t finite[] = {0x4148, 0};
        auto overflow = point; overflow.scale = std::numeric_limits<double>::max();
        if (gateway::decode_value(overflow, finite)) { throw std::runtime_error("缩放溢出未标记无效"); }
        gateway::Config config{"test", "127.0.0.1", 18883};
        gateway::Sample invalid{"d", "p", "float32", 1, "2026-11-01T00:00:00.000Z", std::nullopt, "invalid_value", "online"};
        const auto message = nlohmann::json::parse(gateway::encode_sample(config, invalid));
        if (!message["value"].is_null() || message["quality"] != "invalid_value") {
            throw std::runtime_error("无效值消息不能写成真实0");
        }
        std::cout << "类型极值、四种32位顺序、浮点/倍率和null质量通过\n";
        return 0;
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
