#include <cerrno>
#include <csignal>
#include <fstream>
#include <iostream>
#include <memory>
#include <poll.h>
#include <string>
#include <unistd.h>
#include <modbus.h>

namespace {
volatile std::sig_atomic_t stopped = 0;
void on_signal(int signal) { stopped = signal; }
}

int main(int argc, char** argv)
{
    if (argc != 3) { std::cerr << "用法：modbus_sim <端口> <模式文件>\n"; return 2; }
    try {
        std::size_t consumed = 0;
        const int port = std::stoi(argv[1], &consumed);
        if (consumed != std::string(argv[1]).size() || port < 1 || port > 65535) {
            throw std::runtime_error("模拟端口非法");
        }
        std::signal(SIGINT, on_signal);
        std::signal(SIGTERM, on_signal);
        std::signal(SIGPIPE, SIG_IGN);
        std::unique_ptr<modbus_t, decltype(&modbus_free)> context(modbus_new_tcp("127.0.0.1", port), modbus_free);
        std::unique_ptr<modbus_mapping_t, decltype(&modbus_mapping_free)> mapping(
            modbus_mapping_new(0, 0, 12, 0), modbus_mapping_free);
        if (!context || !mapping) { throw std::runtime_error("模拟器分配失败"); }
        modbus_set_slave(context.get(), 1);
        modbus_set_indication_timeout(context.get(), 0, 200000);
        modbus_set_byte_timeout(context.get(), 0, 50000);
        // Fixed values: 65535, -1234, 0x12345678, -123456, 12.5f,
        // swapped uint16 0x1234, swapped-word uint32 0x12345678.
        const uint16_t values[] = {0xffff, 0xfb2e, 0x1234, 0x5678, 0xfffe, 0x1dc0,
                                   0x4148, 0x0000, 0x3412, 0x5678, 0x1234, 0};
        for (int i = 0; i < 12; ++i) { mapping->tab_registers[i] = values[i]; }
        int listener = modbus_tcp_listen(context.get(), 4);
        if (listener < 0) { throw std::runtime_error("模拟器监听失败（端口可能被占用）"); }
        std::cout << "ready port=" << port << std::endl;
        bool connected = false;
        while (!stopped) {
            pollfd descriptor{connected ? modbus_get_socket(context.get()) : listener, POLLIN, 0};
            const int ready = poll(&descriptor, 1, 100);
            if (ready <= 0) { continue; }
            if (!connected) {
                connected = modbus_tcp_accept(context.get(), &listener) >= 0;
                continue;
            }
            uint8_t query[MODBUS_TCP_MAX_ADU_LENGTH]{};
            const int length = modbus_receive(context.get(), query);
            if (length <= 0) {
                if (length < 0 && (errno == ETIMEDOUT || errno == EINTR)) { continue; }
                modbus_close(context.get()); connected = false; continue;
            }
            std::string mode;
            std::ifstream(argv[2]) >> mode;
            if (mode.empty()) { mode = "normal"; }
            int replied = 0;
            if (mode == "timeout") { continue; }
            if (mode == "disconnect") { modbus_close(context.get()); connected = false; continue; }
            if (mode == "illegal") {
                replied = modbus_reply_exception(context.get(), query, MODBUS_EXCEPTION_ILLEGAL_DATA_ADDRESS);
            } else if (mode == "normal" || mode == "nan" || mode == "low"
                       || mode == "high" || mode == "equal" || mode == "recover") {
                // float32 raw values, scaled by 0.1 in the gateway config:
                // normal=1.25, low=-1, high=3, equal=2, recover=1.5.
                mapping->tab_registers[6] = mode == "nan" ? 0x7fc0
                    : mode == "low" ? 0xc120 : mode == "high" ? 0x41f0
                    : mode == "equal" ? 0x41a0 : mode == "recover" ? 0x4170 : 0x4148;
                mapping->tab_registers[7] = 0;
                replied = modbus_reply(context.get(), query, length, mapping.get());
            } else {
                std::cerr << "无效故障模式：" << mode << std::endl;
                modbus_close(context.get()); connected = false; continue;
            }
            if (replied < 0) { modbus_close(context.get()); connected = false; }
        }
        if (connected) { modbus_close(context.get()); }
        close(listener);
        return 0;
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
