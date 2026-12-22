#pragma once
#include "gateway/publisher.h"
#include <map>
#include <functional>

namespace gateway {
class Runtime {
public:
    explicit Runtime(Config config);
    // Blocking supervisor; invoke on a background thread for GUI use.
    int run(const std::function<bool()>& interrupted = {});
    void request_stop();
    nlohmann::json snapshot() const;
private:
    Config config_;
    StopSignal stop_;
    SampleQueue queue_;
    PublishStats stats_;
    std::atomic<uint64_t> sequence_{0};
    std::atomic<bool> started_{false};
    std::atomic<bool> running_{false};
    std::chrono::steady_clock::time_point created_=std::chrono::steady_clock::now();
    mutable std::mutex mutex_;
    std::map<std::string, Sample> latest_;
    std::map<std::string, std::chrono::steady_clock::time_point> last_response_;
    std::string error_;
};
}
