#pragma once

#include "gateway/config.h"
#include "gateway/queue.h"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <functional>

namespace gateway {
class StopSignal {
public:
    void request();
    bool requested() const;
    bool wait_until(std::chrono::steady_clock::time_point deadline);
    bool wait_for(std::chrono::milliseconds duration);
private:
    std::atomic<bool> stopped_{false};
    std::mutex mutex_;
    std::condition_variable changed_;
};

int retry_delay_ms(unsigned failures);
void collect_device(const Device& device, SampleQueue& queue, StopSignal& stop,
                    std::atomic<uint64_t>& sequence,
                    const std::function<void(const Sample&)>& observe = {});
} // namespace gateway
