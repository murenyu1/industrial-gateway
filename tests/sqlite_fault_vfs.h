#pragma once

#include <sqlite3.h>

#include <string>

namespace gateway::test {
// Registers a test-only VFS which delegates to SQLite's default VFS and can
// inject SQLITE_IOERR_WRITE without changing permissions or exhausting disk.
const char* register_fault_vfs();
void fail_next_write(bool enabled);
} // namespace gateway::test
