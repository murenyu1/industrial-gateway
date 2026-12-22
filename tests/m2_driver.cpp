// Test-only deterministic input and crash barriers. Never linked into gateway.
#include "gateway/publisher.h"
#include <csignal>
#include <iostream>
#include <thread>
#include <nlohmann/json.hpp>

namespace {
std::atomic<bool> interrupted{false};
void signal_stop(int) { interrupted.store(true); }
}

int main(int argc, char** argv)
{
    try {
        if (argc < 3) { throw std::runtime_error("m2_driver seed|run|snapshot CONFIG [COUNT|WINDOW] [WINDOW]"); }
        const std::string action = argv[1];
        const auto config = gateway::load_config(argv[2]);
        if (config.schema_version != 3) { throw std::runtime_error("测试驱动需要版本3配置"); }
        std::string window;
        gateway::SampleQueue* fairness_queue = nullptr;
        bool injected = false;
        if (action == "seed" && argc >= 5) { window = argv[4]; }
        if (action == "run" && argc >= 4) { window = argv[3]; }
        gateway::Store::Hook hook = [&](const std::string& name) {
            if (name.rfind("selected:", 0) == 0) {
                std::cout << nlohmann::json({{"event", "selected"}, {"id", std::stoll(name.substr(9))}}).dump() << std::endl;
                if (fairness_queue && !injected) {
                    injected = true;
                    for (int index = 6; index <= 10; ++index) {
                        gateway::Sample sample;
                        sample.sequence = index; sample.device_id = "fairness"; sample.point_id = "new";
                        sample.data_type = "int32"; sample.sampled_at = "2026-11-02T00:00:00.000Z";
                        sample.value = index; sample.quality = "good"; sample.device_state = "online";
                        fairness_queue->push(std::move(sample));
                    }
                }
            }
            if (name == window) {
                std::cout << nlohmann::json({{"event", "barrier"}, {"window", name}}).dump() << std::endl;
                std::raise(SIGSTOP); // verifier kills only this recorded child
            }
        };
        if (action == "seed") {
            const int count = argc >= 4 ? std::stoi(argv[3]) : 200;
            if (count < 1 || count > 10000) { throw std::runtime_error("固定集合范围1..10000"); }
            gateway::Store store(config.storage, config.gateway_id, hook);
            for (int begin = 0; begin < count; begin += 25) {
                std::vector<std::string> batch;
                for (int index = begin; index < std::min(count, begin + 25); ++index) {
                    gateway::Sample sample;
                    sample.sequence = static_cast<uint64_t>(index + 1);
                    sample.device_id = index % 2 == 0 ? "fixture-a" : "fixture-b";
                    sample.point_id = "point-" + std::to_string(index % 7);
                    sample.data_type = "int32";
                    sample.sampled_at = "2026-11-02T00:00:00.000Z";
                    sample.quality = index % 11 == 0 ? "read_error" : "good";
                    sample.device_state = index % 11 == 0 ? "offline" : "online";
                    if (index % 11 != 0) { sample.value = index * -13.0 + 0.25; }
                    batch.push_back(gateway::encode_sample(config, sample));
                }
                for (const auto& row : store.append(batch)) {
                    std::cout << nlohmann::json({{"event", "committed"}, {"message_id", row.message_id},
                        {"payload", row.payload}, {"hash", row.hash}}).dump() << std::endl;
                }
            }
            std::cout << store.snapshot(true).dump() << std::endl;
            return 0;
        }
        if (action == "snapshot") {
            gateway::Store store(config.storage, config.gateway_id);
            std::cout << store.snapshot(true).dump() << std::endl;
            return 0;
        }
        if (action != "run" && action != "fairness") { throw std::runtime_error("测试动作无效"); }
        std::signal(SIGINT, signal_stop); std::signal(SIGTERM, signal_stop); std::signal(SIGPIPE, SIG_IGN);
        gateway::StopSignal stop;
        gateway::SampleQueue queue(32);
        if (action == "fairness") { fairness_queue = &queue; }
        gateway::PublishStats stats;
        std::exception_ptr error;
        std::thread worker([&] {
            try { gateway::persist_samples(config, queue, stop, stats, hook); }
            catch (...) { error = std::current_exception(); stop.request(); }
        });
        while (!interrupted.load() && !stop.requested()) { stop.wait_for(std::chrono::milliseconds(20)); }
        stop.request(); queue.close(); worker.join();
        if (error) { std::rethrow_exception(error); }
        std::cout << nlohmann::json({{"event", "stopped"}, {"committed", stats.committed.load()},
            {"acked", stats.acknowledged.load()}, {"pending", stats.pending.load()},
            {"published", stats.published.load()}, {"fatal", stats.fatal.load()}}).dump() << std::endl;
        return stats.fatal.load() ? 1 : 0;
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
