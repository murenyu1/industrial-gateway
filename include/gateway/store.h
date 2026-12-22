#pragma once

#include "gateway/config.h"

#include <nlohmann/json.hpp>
#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>
#include "gateway/alarm.h"

namespace gateway {

// Opens an existing database read-only. Never takes the writer's flock or
// creates/migrates a database; identity and alarm rules must match.
nlohmann::json query_alarms(const Config& config, std::size_t limit);

struct StoredMessage {
    int64_t id = 0;
    std::string message_id;
    std::string payload;
    std::string hash;
};

class StoreError : public std::runtime_error {
public:
    StoreError(int code, const std::string& message);
    int code() const noexcept { return code_; }

private:
    int code_;
};

// This class owns one SQLite connection and is deliberately not thread safe.
// Every method, including destruction, must run on its owning database thread.
class Store {
public:
    using Hook = std::function<void(const std::string&)>;

    Store(const StorageConfig& options, const std::string& gateway_id,
          Hook hook = {}, const char* vfs = nullptr);
    ~Store();

    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;
    Store(Store&&) = delete;
    Store& operator=(Store&&) = delete;

    // Each input is a complete schema-version-2 telemetry JSON payload.
    // All inputs commit atomically and receive a stable message_id on success.
    std::vector<StoredMessage> append(const std::vector<std::string>& payloads);

    // Returns and durably marks one row inflight, using a 3-old : 1-new policy.
    std::optional<StoredMessage> next();
    // Freeze the current committed set as backlog after a broker reconnect.
    void begin_recovery();
    void ack(int64_t id);
    // Atomically acknowledge id and reserve the next message. A duplicate
    // acknowledgment returns no message and never reserves an extra row.
    std::optional<StoredMessage> ack_next(int64_t id);
    void retry(int64_t id);
    void prune();
    // Counts are constant-space for production status polling. Set details=true
    // only for a quiescent test evidence snapshot.
    nlohmann::json snapshot(bool details = false) const;

    std::vector<AlarmEvent> load_active_alarms() const;
    void save_alarms(const std::vector<AlarmEvent>& events, const std::string& rules_hash);
    nlohmann::json list_alarms(std::size_t limit) const;

private:
    std::optional<StoredMessage> advance(std::optional<int64_t> acknowledged);
    struct Impl;
    Impl* impl_;
};

} // namespace gateway
