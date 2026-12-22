#include "sqlite_fault_vfs.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <mutex>

namespace gateway::test {
namespace {
struct FaultFile {
    sqlite3_file base;
    sqlite3_file* real;
};

std::atomic<bool> fail_write{false};
sqlite3_vfs* parent = nullptr;
sqlite3_vfs proxy{};
std::once_flag registered;
extern const sqlite3_io_methods methods;

FaultFile* wrapped(sqlite3_file* file) { return reinterpret_cast<FaultFile*>(file); }
int close_file(sqlite3_file* file) { return wrapped(file)->real->pMethods->xClose(wrapped(file)->real); }
int read_file(sqlite3_file* file, void* data, int size, sqlite3_int64 offset)
{
    return wrapped(file)->real->pMethods->xRead(wrapped(file)->real, data, size, offset);
}
int write_file(sqlite3_file* file, const void* data, int size, sqlite3_int64 offset)
{
    if (fail_write.exchange(false)) { return SQLITE_IOERR_WRITE; }
    return wrapped(file)->real->pMethods->xWrite(wrapped(file)->real, data, size, offset);
}
int truncate_file(sqlite3_file* file, sqlite3_int64 size)
{
    return wrapped(file)->real->pMethods->xTruncate(wrapped(file)->real, size);
}
int sync_file(sqlite3_file* file, int flags)
{
    return wrapped(file)->real->pMethods->xSync(wrapped(file)->real, flags);
}
int size_file(sqlite3_file* file, sqlite3_int64* size)
{
    return wrapped(file)->real->pMethods->xFileSize(wrapped(file)->real, size);
}
int lock_file(sqlite3_file* file, int lock) { return wrapped(file)->real->pMethods->xLock(wrapped(file)->real, lock); }
int unlock_file(sqlite3_file* file, int lock) { return wrapped(file)->real->pMethods->xUnlock(wrapped(file)->real, lock); }
int reserved_lock(sqlite3_file* file, int* reserved)
{
    return wrapped(file)->real->pMethods->xCheckReservedLock(wrapped(file)->real, reserved);
}
int control_file(sqlite3_file* file, int op, void* arg)
{
    return wrapped(file)->real->pMethods->xFileControl(wrapped(file)->real, op, arg);
}
int sector_size(sqlite3_file* file) { return wrapped(file)->real->pMethods->xSectorSize(wrapped(file)->real); }
int device_chars(sqlite3_file* file)
{
    return wrapped(file)->real->pMethods->xDeviceCharacteristics(wrapped(file)->real);
}
int shm_map(sqlite3_file* file, int page, int size, int extend, void volatile** result)
{
    const auto* real = wrapped(file)->real->pMethods;
    return real->iVersion >= 2 && real->xShmMap ? real->xShmMap(wrapped(file)->real, page, size, extend, result) : SQLITE_IOERR;
}
int shm_lock(sqlite3_file* file, int offset, int count, int flags)
{
    const auto* real = wrapped(file)->real->pMethods;
    return real->iVersion >= 2 && real->xShmLock ? real->xShmLock(wrapped(file)->real, offset, count, flags) : SQLITE_IOERR;
}
void shm_barrier(sqlite3_file* file)
{
    const auto* real = wrapped(file)->real->pMethods;
    if (real->iVersion >= 2 && real->xShmBarrier) { real->xShmBarrier(wrapped(file)->real); }
}
int shm_unmap(sqlite3_file* file, int remove)
{
    const auto* real = wrapped(file)->real->pMethods;
    return real->iVersion >= 2 && real->xShmUnmap ? real->xShmUnmap(wrapped(file)->real, remove) : SQLITE_OK;
}
int fetch_file(sqlite3_file* file, sqlite3_int64 offset, int size, void** result)
{
    const auto* real = wrapped(file)->real->pMethods;
    return real->iVersion >= 3 && real->xFetch ? real->xFetch(wrapped(file)->real, offset, size, result) : SQLITE_OK;
}
int unfetch_file(sqlite3_file* file, sqlite3_int64 offset, void* result)
{
    const auto* real = wrapped(file)->real->pMethods;
    return real->iVersion >= 3 && real->xUnfetch ? real->xUnfetch(wrapped(file)->real, offset, result) : SQLITE_OK;
}

extern const sqlite3_io_methods methods = {3, close_file, read_file, write_file, truncate_file,
    sync_file, size_file, lock_file, unlock_file, reserved_lock, control_file, sector_size,
    device_chars, shm_map, shm_lock, shm_barrier, shm_unmap, fetch_file, unfetch_file};

int open_file(sqlite3_vfs* vfs, const char* name, sqlite3_file* file, int flags, int* out_flags)
{
    auto* wrapper = wrapped(file);
    wrapper->real = reinterpret_cast<sqlite3_file*>(reinterpret_cast<unsigned char*>(file) + sizeof(FaultFile));
    std::memset(wrapper->real, 0, static_cast<std::size_t>(parent->szOsFile));
    const int result = parent->xOpen(parent, name, wrapper->real, flags, out_flags);
    if (result != SQLITE_OK) { wrapper->real = nullptr; return result; }
    wrapper->base.pMethods = &methods;
    (void)vfs;
    return SQLITE_OK;
}
int delete_file(sqlite3_vfs* vfs, const char* name, int sync_dir)
{
    return parent->xDelete(parent, name, sync_dir);
}
int access_file(sqlite3_vfs* vfs, const char* name, int flags, int* result)
{
    return parent->xAccess(parent, name, flags, result);
}
int full_path(sqlite3_vfs* vfs, const char* name, int size, char* output)
{
    return parent->xFullPathname(parent, name, size, output);
}
void* dl_open(sqlite3_vfs* vfs, const char* name)
{
    return parent->xDlOpen ? parent->xDlOpen(parent, name) : nullptr;
}
void dl_error(sqlite3_vfs* vfs, int size, char* message)
{
    if (parent->xDlError) { parent->xDlError(parent, size, message); }
}
void (*dl_sym(sqlite3_vfs* vfs, void* handle, const char* name))(void)
{
    return parent->xDlSym ? parent->xDlSym(parent, handle, name) : nullptr;
}
void dl_close(sqlite3_vfs* vfs, void* handle)
{
    if (parent->xDlClose) { parent->xDlClose(parent, handle); }
}
int randomness(sqlite3_vfs* vfs, int size, char* output) { return parent->xRandomness(parent, size, output); }
int sleep(sqlite3_vfs* vfs, int microseconds) { return parent->xSleep(parent, microseconds); }
int current_time(sqlite3_vfs* vfs, double* time) { return parent->xCurrentTime(parent, time); }
int last_error(sqlite3_vfs* vfs, int size, char* message)
{
    return parent->xGetLastError ? parent->xGetLastError(parent, size, message) : 0;
}
int current_time_int(sqlite3_vfs* vfs, sqlite3_int64* time)
{
    return parent->iVersion >= 2 && parent->xCurrentTimeInt64 ? parent->xCurrentTimeInt64(parent, time) : SQLITE_OK;
}

void register_vfs()
{
    parent = sqlite3_vfs_find(nullptr);
    proxy = *parent;
    proxy.iVersion = std::min(parent->iVersion, 2);
    proxy.szOsFile = static_cast<int>(sizeof(FaultFile)) + parent->szOsFile;
    proxy.zName = "gateway-test-ioerr";
    proxy.pAppData = parent;
    proxy.xOpen = open_file;
    proxy.xDelete = delete_file;
    proxy.xAccess = access_file;
    proxy.xFullPathname = full_path;
    proxy.xDlOpen = dl_open;
    proxy.xDlError = dl_error;
    proxy.xDlSym = dl_sym;
    proxy.xDlClose = dl_close;
    proxy.xRandomness = randomness;
    proxy.xSleep = sleep;
    proxy.xCurrentTime = current_time;
    proxy.xGetLastError = last_error;
    proxy.xCurrentTimeInt64 = current_time_int;
    sqlite3_vfs_register(&proxy, 0);
}
} // namespace

const char* register_fault_vfs()
{
    std::call_once(registered, register_vfs);
    return proxy.zName;
}

void fail_next_write(bool enabled) { fail_write.store(enabled); }
} // namespace gateway::test
