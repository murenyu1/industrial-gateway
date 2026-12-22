#pragma once

#include "gateway/collector.h"
#include "gateway/store.h"
#include <atomic>
#include <string>

namespace gateway {
struct PublishStats {
    std::atomic<bool> connected{false};
    std::atomic<bool> fatal{false};
    std::atomic<uint64_t> published{0};
    std::atomic<uint64_t> failures{0};
    std::atomic<uint64_t> inflight{0};
    std::atomic<uint64_t> stop_dropped{0};
    std::atomic<uint64_t> committed{0};
    std::atomic<uint64_t> acknowledged{0};
    std::atomic<uint64_t> pending{0};
    std::atomic<uint64_t> history{0};
    std::atomic<uint64_t> database_bytes{0};
    std::atomic<uint64_t> persist_rejected{0};
    std::atomic<uint64_t> store_failures{0};
    std::atomic<uint64_t> busy_errors{0};
    std::atomic<uint64_t> full_errors{0};
    std::atomic<uint64_t> io_errors{0};
};

// A transport token is valid only within the matching connection and attempt.
// The callback can arrive before publishMessage returns its token.
class DeliveryTracker {
public:
    void begin(uint64_t connection, uint64_t attempt);
    bool confirm(uint64_t connection, uint64_t attempt, int token);
    bool matches(uint64_t connection, uint64_t attempt, int token) const;
private:
    uint64_t connection_ = 0;
    uint64_t attempt_ = 0;
    int token_ = 0;
    bool confirmed_ = false;
};

std::string encode_sample(const Config& config, const Sample& sample);
void publish_samples(const Config& config, SampleQueue& queue, StopSignal& stop,
                     PublishStats& stats);
void persist_samples(const Config& config, SampleQueue& queue, StopSignal& stop,
                     PublishStats& stats, Store::Hook hook = {});
} // namespace gateway
