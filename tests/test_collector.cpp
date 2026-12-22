#include "gateway/collector.h"

#include <iostream>
#include <stdexcept>
#include <thread>

int main()
{
    using namespace std::chrono_literals;
    try {
        const int expected[] = {500, 500, 1000, 2000, 4000, 4000};
        for (unsigned i = 0; i < 6; ++i) {
            if (gateway::retry_delay_ms(i) != expected[i]) { throw std::runtime_error("退避边界错误"); }
        }
        gateway::StopSignal stop;
        const auto start = std::chrono::steady_clock::now();
        bool interrupted = false;
        std::thread waiter([&] { interrupted = stop.wait_for(10s); });
        std::this_thread::sleep_for(20ms);
        stop.request(); waiter.join();
        if (!interrupted || std::chrono::steady_clock::now() - start > 500ms
            || !stop.wait_for(10s)) { throw std::runtime_error("退避停止没有及时唤醒"); }
        gateway::StopSignal timeout;
        if (timeout.wait_for(20ms)) { throw std::runtime_error("调度等待误判停止"); }
        std::cout << "退避上限、停止唤醒和调度等待通过；真实设备故障见集成验收\n";
        return 0;
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
