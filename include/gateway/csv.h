#pragma once

#include "gateway/history.h"
#include <cstddef>
#include <memory>
#include <string>

namespace gateway {
// Atomically saves exactly the frozen rows in page; returns exported row count.
// Cancellation or write failure preserves any pre-existing destination file.
std::size_t save_csv(const HistoryPage& page, HistoryKind kind, const std::string& path,
                     const std::shared_ptr<std::atomic_bool>& cancelled = {});
}
