#include "gateway/collector.h"
#include "gateway/decode.h"

#include <arpa/inet.h>
#include <cerrno>
#include <ctime>
#include <fcntl.h>
#include <iomanip>
#include <memory>
#include <netinet/tcp.h>
#include <poll.h>
#include <sstream>
#include <sys/socket.h>
#include <unistd.h>
#include <modbus.h>

namespace gateway {
void StopSignal::request()
{
    // Change the wait predicate under its mutex to avoid a lost notification.
    std::lock_guard<std::mutex> lock(mutex_);
    stopped_.store(true);
    changed_.notify_all();
}
bool StopSignal::requested() const { return stopped_.load(); }
bool StopSignal::wait_until(std::chrono::steady_clock::time_point deadline)
{
    std::unique_lock<std::mutex> lock(mutex_);
    return changed_.wait_until(lock, deadline, [&] { return requested(); });
}
bool StopSignal::wait_for(std::chrono::milliseconds duration)
{
    return wait_until(std::chrono::steady_clock::now() + duration);
}
int retry_delay_ms(unsigned failures)
{
    return 500 * (1 << std::min(failures > 0 ? failures - 1 : 0U, 3U));
}

namespace {
using Clock = std::chrono::steady_clock;

std::string timestamp()
{
    const auto now = std::chrono::system_clock::now();
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    const time_t seconds = static_cast<time_t>(millis / 1000);
    tm utc{};
    gmtime_r(&seconds, &utc);
    std::ostringstream output;
    output << std::put_time(&utc, "%Y-%m-%dT%H:%M:%S") << '.'
           << std::setw(3) << std::setfill('0') << millis % 1000 << 'Z';
    return output.str();
}

int connect_socket(const Device& device, StopSignal& stop)
{
    const int socket_fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (socket_fd < 0) { return -1; }
    const int flags = fcntl(socket_fd, F_GETFL, 0);
    if (flags < 0 || fcntl(socket_fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        close(socket_fd); return -1;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<uint16_t>(device.port));
    if (inet_pton(AF_INET, device.host.c_str(), &address.sin_addr) != 1) {
        close(socket_fd); return -1;
    }
    int result = connect(socket_fd, reinterpret_cast<sockaddr*>(&address), sizeof(address));
    if (result < 0 && errno == EINPROGRESS) {
        const auto deadline = Clock::now() + std::chrono::milliseconds(200);
        while (!stop.requested() && Clock::now() < deadline) {
            pollfd descriptor{socket_fd, POLLOUT, 0};
            result = poll(&descriptor, 1, 20);
            if (result > 0) {
                int error = 0;
                socklen_t size = sizeof(error);
                result = getsockopt(socket_fd, SOL_SOCKET, SO_ERROR, &error, &size) == 0 && error == 0 ? 0 : -1;
                break;
            }
            if (result < 0 && errno != EINTR) { break; }
            result = -1;
        }
    }
    if (result < 0 || stop.requested() || fcntl(socket_fd, F_SETFL, flags) < 0) {
        close(socket_fd); return -1;
    }
    const int enabled = 1;
    setsockopt(socket_fd, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled));
    return socket_fd;
}

void dispose(modbus_t* context)
{
    if (context) { modbus_close(context); modbus_free(context); }
}
} // namespace

void collect_device(const Device& device, SampleQueue& queue, StopSignal& stop,
                    std::atomic<uint64_t>& sequence,
                    const std::function<void(const Sample&)>& observe)
{
    std::unique_ptr<modbus_t, decltype(&dispose)> context(nullptr, dispose);
    auto next_cycle = Clock::now();
    auto retry_at = next_cycle;
    unsigned failures = 0;
    while (!stop.requested()) {
        if (!context && Clock::now() >= retry_at) {
            context.reset(modbus_new_tcp(device.host.c_str(), device.port));
            if (context) {
                modbus_set_slave(context.get(), device.slave);
                modbus_set_response_timeout(context.get(), 0, 200000);
                modbus_set_byte_timeout(context.get(), 0, 50000);
                const int socket_fd = connect_socket(device, stop);
                if (socket_fd < 0) { context.reset(); }
                else { modbus_set_socket(context.get(), socket_fd); }
            }
            if (!context) {
                failures = std::min(failures + 1, 4U);
                retry_at = Clock::now() + std::chrono::milliseconds(retry_delay_ms(failures));
            }
        }
        for (const auto& point : device.points) {
            if (stop.requested()) { break; }
            Sample sample;
            sample.device_id = device.id;
            sample.point_id = point.id;
            sample.data_type = point.type;
            sample.quality = "read_error";
            sample.device_state = "offline";
            uint16_t registers[2]{};
            if (context) {
                const int count = register_count(point.type);
                if (modbus_read_registers(context.get(), point.address, count, registers) == count) {
                    failures = 0;
                    sample.value = decode_value(point, registers);
                    sample.quality = sample.value ? "good" : "invalid_value";
                    sample.device_state = "online";
                    sample.communication_ok = true;
                } else {
                    sample.communication_ok = errno >= EMBXILFUN && errno <= EMBXGTAR;
                    sample.device_state = sample.communication_ok ? "degraded" : "offline";
                    if (sample.communication_ok) {
                        // A Modbus exception is a complete protocol response.
                        // Keep the healthy transport and poll the next point;
                        // reconnect backoff would invent gaps and false offline.
                        failures = 0;
                    } else {
                        context.reset();
                        failures = std::min(failures + 1, 4U);
                        retry_at = Clock::now() + std::chrono::milliseconds(retry_delay_ms(failures));
                    }
                }
            }
            sample.sequence = sequence.fetch_add(1) + 1;
            sample.sampled_at = timestamp();
            sample.sampled_steady = Clock::now();
            if (observe) { observe(sample); }
            queue.push(std::move(sample));
        }
        next_cycle += std::chrono::milliseconds(device.period_ms);
        // Skip missed deadlines instead of creating a catch-up burst.
        if (next_cycle < Clock::now()) { next_cycle = Clock::now() + std::chrono::milliseconds(device.period_ms); }
        stop.wait_until(next_cycle);
    }
}
} // namespace gateway
