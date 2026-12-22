#pragma once

#include "gateway/sample.h"
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <stdexcept>

namespace gateway {
struct QueueStats {
    uint64_t pushed = 0;
    uint64_t popped = 0;
    uint64_t dropped_oldest = 0;
    uint64_t stop_dropped = 0;
    std::size_t depth = 0;
    std::size_t high_water = 0;
};

class SampleQueue {
public:
    explicit SampleQueue(std::size_t capacity) : capacity_(capacity)
    {
        if (!capacity) { throw std::invalid_argument("队列容量必须大于 0"); }
    }

    void push(Sample sample)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++stats_.pushed;
        if (closed_) { ++stats_.stop_dropped; return; }
        if (items_.size() == capacity_) {
            items_.pop_front();
            ++stats_.dropped_oldest;
        }
        items_.push_back(std::move(sample));
        stats_.high_water = std::max(stats_.high_water, items_.size());
        ready_.notify_one();
    }

    bool pop(Sample& sample, std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        ready_.wait_for(lock, timeout, [&] { return closed_ || !items_.empty(); });
        if (closed_ || items_.empty()) { return false; }
        sample = std::move(items_.front());
        items_.pop_front();
        ++stats_.popped;
        return true;
    }

    void close()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
        stats_.stop_dropped += items_.size();
        items_.clear();
        ready_.notify_all();
    }

    QueueStats stats() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto result = stats_;
        result.depth = items_.size();
        return result;
    }

private:
    const std::size_t capacity_;
    mutable std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<Sample> items_;
    QueueStats stats_;
    bool closed_ = false;
};
} // namespace gateway
