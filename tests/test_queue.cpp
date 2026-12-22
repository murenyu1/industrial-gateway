#include "gateway/queue.h"

#include <atomic>
#include <iostream>
#include <stdexcept>
#include <thread>

int main()
{
    using namespace std::chrono_literals;
    try {
        gateway::SampleQueue queue(2);
        for (uint64_t id = 1; id <= 3; ++id) {
            gateway::Sample sample; sample.sequence = id; queue.push(sample);
        }
        gateway::Sample sample;
        if (!queue.pop(sample, 0ms) || sample.sequence != 2
            || !queue.pop(sample, 0ms) || sample.sequence != 3
            || queue.pop(sample, 0ms) || queue.stats().dropped_oldest != 1) {
            throw std::runtime_error("满队列没有丢弃最旧项");
        }
        gateway::SampleQueue concurrent(4);
        std::atomic<int> finished{0};
        auto produce = [&] {
            for (int i = 0; i < 1000; ++i) { concurrent.push({}); }
            ++finished;
        };
        std::thread first(produce), second(produce);
        uint64_t consumed = 0;
        while (finished.load() != 2 || concurrent.stats().depth != 0) {
            if (concurrent.pop(sample, 1ms)) { ++consumed; }
        }
        first.join(); second.join();
        auto stats = concurrent.stats();
        if (stats.pushed != 2000 || stats.popped != consumed || stats.high_water > 4
            || stats.pushed != stats.popped + stats.dropped_oldest) {
            throw std::runtime_error("并发队列容量或计数不守恒");
        }
        bool returned = false;
        std::thread waiter([&] { returned = !concurrent.pop(sample, 5s); });
        std::this_thread::sleep_for(20ms);
        concurrent.close(); waiter.join();
        if (!returned) { throw std::runtime_error("关闭未唤醒等待线程"); }
        concurrent.push({});
        if (concurrent.stats().stop_dropped != 1 || concurrent.stats().depth != 0) {
            throw std::runtime_error("停止后入队丢弃未计数");
        }
        std::cout << "满队列策略、并发容量/计数和关闭唤醒通过\n";
        return 0;
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
