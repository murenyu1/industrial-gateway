#include "gateway/store.h"
#include "sqlite_fault_vfs.h"

#include <sqlite3.h>
#include <nlohmann/json.hpp>

#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
void check(bool condition, const char* message)
{
    if (!condition) { throw std::runtime_error(message); }
}

std::filesystem::path temp_dir()
{
    std::string pattern = "/tmp/gateway-store-test.XXXXXX";
    char* path = mkdtemp(pattern.data());
    if (!path) { throw std::runtime_error("mkdtemp 创建测试目录失败"); }
    return path;
}

gateway::StorageConfig options(const std::filesystem::path& directory, const std::string& name = "queue.db")
{
    gateway::StorageConfig value;
    value.path = (directory / name).string();
    value.max_pending = 50000;
    value.max_history = 100000;
    value.history_days = 7;
    value.max_bytes = 268435456;
    value.busy_timeout_ms = 10;
    return value;
}

std::string payload(uint64_t sequence, std::string point = "p")
{
    return nlohmann::json({{"schema_version", 2}, {"message_type", "telemetry"},
        {"gateway_id", "gateway-test"}, {"device_id", "dev"}, {"point_id", std::move(point)},
        {"data_type", "uint16"}, {"sequence", sequence}, {"sampled_at", "2026-11-02T00:00:00Z"},
        {"value", sequence}, {"quality", "good"}, {"device_state", "online"}}).dump();
}

void check_integrity(const std::string& path)
{
    sqlite3* db = nullptr;
    check(sqlite3_open_v2(path.c_str(), &db, SQLITE_OPEN_READONLY, nullptr) == SQLITE_OK,
          "数据库只读检查打开失败");
    sqlite3_stmt* statement = nullptr;
    check(sqlite3_prepare_v2(db, "PRAGMA integrity_check", -1, &statement, nullptr) == SQLITE_OK,
          "integrity_check 编译失败");
    const bool valid = sqlite3_step(statement) == SQLITE_ROW
        && std::string(reinterpret_cast<const char*>(sqlite3_column_text(statement, 0))) == "ok";
    sqlite3_finalize(statement);
    sqlite3_close(db);
    check(valid, "integrity_check 未通过");
}

void age_all_history(const std::string& path)
{
    sqlite3* db = nullptr;
    check(sqlite3_open(path.c_str(), &db) == SQLITE_OK, "历史过期测试辅助连接打开失败");
    char* error = nullptr;
    const int result = sqlite3_exec(db,
        "UPDATE history SET created_at=CAST(strftime('%s','now') AS INTEGER)-172800",
        nullptr, nullptr, &error);
    const std::string message = error ? error : "";
    sqlite3_free(error);
    sqlite3_close(db);
    check(result == SQLITE_OK, ("历史过期测试更新时间失败：" + message).c_str());
}

void stable_recovery_ack_and_lock(const std::filesystem::path& dir)
{
    const auto config = options(dir);
    gateway::StoredMessage first;
    {
        gateway::Store store(config, "gateway-test");
        first = store.append({payload(1)}).front();
        check(first.message_id.find(':') != std::string::npos, "message_id 缺少数据库 UUID 和序号");
        check(nlohmann::json::parse(first.payload).at("schema_version") == 3,
              "入库消息没有升级到 schema_version=3");
        check(store.snapshot().at("pending") == 1, "提交后 outbox 数量错误");
        bool locked = false;
        try { gateway::Store competing(config, "gateway-test"); }
        catch (const std::runtime_error&) { locked = true; }
        check(locked, "同一路径允许第二个进程连接");
    }
    {
        gateway::Store store(config, "gateway-test");
        const auto recovered = store.next();
        check(recovered && recovered->message_id == first.message_id
                  && recovered->payload == first.payload && recovered->hash == first.hash,
              "进程重启没有恢复同一 message_id 和原始负载");
        store.ack(recovered->id);
        store.ack(recovered->id);
        const auto state = store.snapshot();
        check(state.at("committed") == 1 && state.at("acked") == 1
                  && state.at("pending") == 0 && state.at("history") == 1,
              "重复确认没有幂等保留历史");
        check(state.at("db_uuid").get<std::string>().size() == 36
                  && state.at("page_count").get<int64_t>() > 0
                  && state.at("max_page_count").get<int64_t>() > 0,
              "数据库快照缺少容量与 UUID 元数据");
    }
    bool wrong_gateway = false;
    try { gateway::Store store(config, "different-gateway"); }
    catch (const gateway::StoreError& error) { wrong_gateway = error.code() == SQLITE_MISMATCH; }
    check(wrong_gateway, "不同 gateway_id 被允许打开既有数据库");
}

void commit_rollback_and_ack_windows(const std::filesystem::path& dir)
{
    auto config = options(dir, "rollback.db");
    {
        bool fail_once = true;
        gateway::Store store(config, "gateway-test", [&fail_once](const std::string& window) {
            if (window == "before_commit" && fail_once) {
                fail_once = false;
                throw std::runtime_error("simulated precommit crash");
            }
        });
        bool failed = false;
        try { (void)store.append({payload(1)}); }
        catch (const std::runtime_error&) { failed = true; }
        check(failed && store.snapshot().at("committed") == 0,
              "提交前异常没有原子回滚全部数据");
        (void)store.append({payload(2)});
        check(store.snapshot().at("committed") == 1, "回滚事务消耗或损坏后续存储");
    }

    config = options(dir, "committed.db");
    gateway::StoredMessage committed;
    {
        gateway::Store store(config, "gateway-test", [](const std::string& window) {
            if (window == "after_commit") { throw std::runtime_error("simulated postcommit crash"); }
        });
        bool failed = false;
        try { (void)store.append({payload(3)}); }
        catch (const std::runtime_error&) { failed = true; }
        check(failed && store.snapshot().at("pending") == 1,
              "提交后异常错误回滚了已提交待发数据");
    }
    {
        gateway::Store store(config, "gateway-test");
        committed = *store.next();
        bool failed = false;
        // Exercise the pre-commit and post-commit local ACK crash boundaries.
        gateway::Store preack(options(dir, "preack.db"), "gateway-test", [](const std::string& name) {
            if (name == "before_ack_commit") { throw std::runtime_error("simulated preack crash"); }
        });
        const auto item = preack.append({payload(5)}).front();
        (void)preack.next();
        try { preack.ack(item.id); }
        catch (const std::runtime_error&) { failed = true; }
        check(failed && preack.snapshot().at("pending") == 1,
              "确认提交前崩溃错误移除了 outbox 消息");
        preack.retry(item.id);
        check(preack.next().has_value(), "失败确认后记录无法重试");
        store.ack(committed.id);
    }

    config = options(dir, "postack.db");
    const auto after_ack = [&] {
        gateway::Store store(config, "gateway-test", [](const std::string& name) {
            if (name == "after_ack_commit") { throw std::runtime_error("simulated postack crash"); }
        });
        const auto item = store.append({payload(6)}).front();
        check(store.next().has_value(), "提交后确认测试消息没有进入 inflight");
        bool failed = false;
        try { store.ack(item.id); }
        catch (const std::runtime_error&) { failed = true; }
        check(failed && store.snapshot().at("acked") == 1 && store.snapshot().at("pending") == 0,
              "确认事务提交后异常改变了已提交状态");
    };
    after_ack();
    {
        gateway::Store recovered(options(dir, "postack.db"), "gateway-test");
        recovered.ack(1);
        check(recovered.snapshot().at("committed") == 1 && recovered.snapshot().at("acked") == 1
                  && recovered.snapshot().at("history") == 1,
              "确认提交后重启没有幂等恢复历史");
    }
}

void combined_ack_and_reservation(const std::filesystem::path& dir)
{
    bool fail = false;
    {
        gateway::Store store(options(dir, "combined.db"), "gateway-test", [&](const std::string& hook) {
            if (fail && hook == "before_ack_commit") { throw std::runtime_error("combined rollback"); }
        });
        (void)store.append({payload(1), payload(2), payload(3), payload(4)});
        store.begin_recovery();
        (void)store.append({payload(5), payload(6)});
        const auto first = *store.next();
        fail = true;
        bool rejected = false;
        try { (void)store.ack_next(first.id); } catch (const std::runtime_error&) { rejected = true; }
        check(rejected && store.snapshot().at("acked") == 0 && store.snapshot().at("pending") == 6
            && store.snapshot().at("inflight_count") == 1, "合并事务失败未回滚确认与下一条预留");
        fail = false;
        const auto second = store.ack_next(first.id);
        check(second && second->id == 2, "合并事务未按顺序预留下一条");
        check(!store.ack_next(first.id) && store.snapshot().at("inflight_count") == 1,
            "重复确认额外预留或改变在途消息");
        rejected = false;
        try { (void)store.ack_next(99999); } catch (const gateway::StoreError&) { rejected = true; }
        check(rejected && store.snapshot().at("acked") == 1, "未知确认改变已提交状态");
        const auto third = store.ack_next(second->id);
        check(third && third->id == 3, "回滚错误推进公平性计数");
        const auto fresh = store.ack_next(third->id);
        check(fresh && fresh->id == 5, "合并确认未保持3旧1新公平性");
    }
    {
        gateway::Store recovered(options(dir, "combined.db"), "gateway-test");
        check(recovered.snapshot().at("acked") == 3 && recovered.snapshot().at("inflight_count") == 0,
            "合并提交后重启未恢复已确认与未发送记录");
    }
    {
        gateway::Store store(options(dir, "combined-postcommit.db"), "gateway-test", [](const std::string& hook) {
            if (hook == "after_ack_commit") { throw std::runtime_error("combined postcommit crash"); }
        });
        (void)store.append({payload(1),payload(2)});
        const auto first = *store.next();
        bool failed = false;
        try { (void)store.ack_next(first.id); } catch (const std::runtime_error&) { failed = true; }
        check(failed && store.snapshot().at("acked") == 1 && store.snapshot().at("inflight_count") == 1,
            "合并提交后异常未保留当前确认及下一条持久预留");
    }
    {
        gateway::Store recovered(options(dir, "combined-postcommit.db"), "gateway-test");
        const auto next = recovered.next();
        check(next && next->id == 2, "合并提交后崩溃丢失未发送记录");
        check(!recovered.ack_next(next->id) && recovered.snapshot().at("pending") == 0,
            "最后一条合并确认未清空待发集合");
    }
}

void capacity_and_fairness(const std::filesystem::path& dir)
{
    auto config = options(dir, "capacity.db");
    config.max_pending = 2;
    {
        gateway::Store store(config, "gateway-test");
        const auto first = store.append({payload(1), payload(2)});
        bool full = false;
        try { (void)store.append({payload(3)}); }
        catch (const gateway::StoreError& error) { full = error.code() == SQLITE_FULL; }
        check(full && store.snapshot().at("committed") == 2 && store.snapshot().at("pending") == 2,
              "pending 到限没有拒绝整批新记录");
        (void)first;
    }
    config.max_pending = 1;
    {
        gateway::Store reopened_with_lower_limit(config, "gateway-test");
        bool full = false;
        try { (void)reopened_with_lower_limit.append({payload(3)}); }
        catch (const gateway::StoreError& error) { full = error.code() == SQLITE_FULL; }
        check(full && reopened_with_lower_limit.snapshot().at("pending") == 2,
              "已有pending超过新配置容量时发生了无符号下溢或超限入库");
    }

    config = options(dir, "fairness.db");
    {
        gateway::Store before_restart(config, "gateway-test");
        (void)before_restart.append({payload(1), payload(2), payload(3), payload(4), payload(5)});
    }
    gateway::Store recovered(config, "gateway-test");
    (void)recovered.append({payload(6), payload(7), payload(8), payload(9), payload(10)});
    std::vector<std::string> order;
    for (int index = 0; index < 4; ++index) {
        const auto message = recovered.next();
        check(message.has_value(), "公平性队列意外为空");
        order.push_back(nlohmann::json::parse(message->payload).at("sequence").dump());
        recovered.ack(message->id);
    }
    check(order == std::vector<std::string>({"1", "2", "3", "6"}),
          "旧/新待发没有遵循 3:1 公平顺序");
    auto state = recovered.snapshot();
    check(state.at("committed") == 10 && state.at("acked") == 4 && state.at("pending") == 6,
          "固定输入的已提交/确认/待发集合计数不守恒");
}

void retention_and_sqlite_faults(const std::filesystem::path& dir)
{
    auto config = options(dir, "retention.db");
    config.max_history = 2;
    gateway::Store history(config, "gateway-test");
    for (int index = 0; index < 3; ++index) {
        const auto message = history.append({payload(static_cast<uint64_t>(index))}).front();
        (void)history.next();
        history.ack(message.id);
    }
    history.prune();
    const auto retained = history.snapshot();
    check(retained.at("history") == 2 && retained.at("committed") == 3 && retained.at("acked") == 3,
          "历史保留淘汰了账本或超过条数限制");

    config = options(dir, "expired-history.db");
    config.history_days = 1;
    gateway::StoredMessage expired_id, expired_pending;
    {
        gateway::Store store(config, "gateway-test");
        expired_id = store.append({payload(1, "will-expire")}).front();
        expired_pending = store.append({payload(2, "still-pending")}).front();
        const auto selected = store.next();
        check(selected && selected->id == expired_id.id, "历史时效用例没有先确认旧记录");
        store.ack(selected->id);
        check(store.snapshot().at("pending") == 1 && store.snapshot().at("history") == 2,
              "历史时效用例初始集合错误");
    }
    age_all_history(config.path);
    {
        gateway::Store reopened(config, "gateway-test");
        reopened.prune();
        const auto state = reopened.snapshot(true);
        check(state.at("committed") == 2 && state.at("acked") == 1
                  && state.at("pending") == 1 && state.at("history") == 1,
              "历史到期清理误删pending或账本记录");
        check(state.at("committed_records").at(0).at("message_id") == expired_id.message_id
                  && state.at("committed_records").at(1).at("message_id") == expired_pending.message_id,
              "历史到期清理改变稳定消息账本");
        check(state.at("history_records").at(0).at("message_id") == expired_pending.message_id,
              "历史到期清理未保留待发payload，或仍保留已确认到期历史");
    }

    const auto busy_config = options(dir, "busy.db");
    {
        gateway::Store busy(busy_config, "gateway-test");
        sqlite3* blocker = nullptr;
        check(sqlite3_open(busy_config.path.c_str(), &blocker) == SQLITE_OK, "BUSY测试辅助连接打开失败");
        check(sqlite3_exec(blocker, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr) == SQLITE_OK,
              "BUSY测试辅助连接拿锁失败");
        bool did_block = false;
        try { (void)busy.append({payload(1)}); }
        catch (const gateway::StoreError& error) { did_block = error.code() == SQLITE_BUSY; }
        sqlite3_exec(blocker, "ROLLBACK", nullptr, nullptr, nullptr);
        sqlite3_close(blocker);
        check(did_block, "SQLite busy_timeout 未有限失败并返回 SQLITE_BUSY");
    }

    auto full_config = options(dir, "database-full.db");
    full_config.max_bytes = 256 * 1024;
    bool hit_full = false;
    int successful_large_rows = 0;
    gateway::StoredMessage first_full_record;
    try {
        gateway::Store bounded(full_config, "gateway-test");
        first_full_record = bounded.append({payload(0, "preserved-first")}).front();
        for (int index = 1; index <= 100; ++index) {
            auto large = nlohmann::json::parse(payload(static_cast<uint64_t>(index)));
            large["point_id"] = std::string(24000, static_cast<char>('a' + index % 26));
            try {
                (void)bounded.append({large.dump()});
                ++successful_large_rows;
            } catch (const gateway::StoreError& error) {
                if (error.code() != SQLITE_FULL) { throw; }
                const auto state = bounded.snapshot(true);
                check(state.at("committed") == 1 + successful_large_rows
                          && state.at("pending") == 1 + successful_large_rows,
                      "SQLite FULL 后部分写入了失败事务账本/outbox");
                const auto& first_record = state.at("committed_records").at(0);
                const auto& first_history = state.at("history_records").at(0);
                check(first_record.at("message_id") == first_full_record.message_id
                          && first_record.at("hash") == first_full_record.hash
                          && first_history.at("payload") == first_full_record.payload,
                      "SQLite FULL 破坏了先前已提交的payload/hash");
                hit_full = true;
                break;
            }
        }
        check(hit_full && successful_large_rows > 1,
              "SQLite FULL 未在多笔有效 JSON 数据提交后出现");
    } catch (const gateway::StoreError& error) { hit_full = error.code() == SQLITE_FULL; }
    check(hit_full && successful_large_rows > 1, "max_page_count 没有保护既有有效数据并拒绝超限新写入");
    check_integrity(full_config.path);
    {
        gateway::Store reopened(full_config, "gateway-test");
        const auto state = reopened.snapshot(true);
        check(state.at("committed_records").at(0).at("message_id") == first_full_record.message_id
                  && state.at("history_records").at(0).at("payload") == first_full_record.payload
                  && state.at("database_bytes") <= full_config.max_bytes,
              "SQLite FULL 后重启丢失已提交记录或突破主库容量上限");
    }

    const auto fault_path = (dir / "ioerr.db").string();
    auto fault_config = options(dir, "ioerr.db");
    const char* vfs = gateway::test::register_fault_vfs();
    {
        gateway::Store store(fault_config, "gateway-test", {}, vfs);
        gateway::test::fail_next_write(true);
        bool io_error = false;
        try { (void)store.append({payload(1)}); }
        catch (const gateway::StoreError& error) { io_error = error.code() == SQLITE_IOERR; }
        check(io_error && store.snapshot().at("committed") == 0,
              "测试VFS注入的写入错误没有回滚未提交记录");
        gateway::test::fail_next_write(false);
    }
    check_integrity(fault_path);

    const auto readonly = (dir / "readonly.db").string();
    {
        gateway::Store create(options(dir, "readonly.db"), "gateway-test");
        (void)create.append({payload(1)});
    }
    chmod(readonly.c_str(), 0444);
    if (geteuid() != 0) {
        bool read_only = false;
        try { gateway::Store rejected(options(dir, "readonly.db"), "gateway-test"); }
        catch (const gateway::StoreError& error) { read_only = error.code() == SQLITE_READONLY; }
        check(read_only, "只读 SQLite 文件被误认为可写成功");
        chmod(readonly.c_str(), 0600);
    }
}
} // namespace

int main()
{
    try {
        const auto directory = temp_dir();
        stable_recovery_ack_and_lock(directory);
        {
            auto config = options(directory, "alias-owner.db");
            gateway::Store owner(config, "gateway-test");
            (void)owner.append({payload(1)});
            const auto symlink = directory / "symbolic-alias.db";
            std::filesystem::create_symlink(config.path, symlink);
            const auto hardlink = directory / "hard-alias.db";
            for (const auto& alias : {std::filesystem::path(config.path), symlink, hardlink}) {
                if (alias == hardlink) { std::filesystem::create_hard_link(config.path, hardlink); }
                const pid_t child = fork();
                check(child >= 0, "别名锁测试fork失败");
                if (child == 0) {
                    auto other = config; other.path = alias.string();
                    try { gateway::Store competing(other, "gateway-test"); _exit(1); }
                    catch (const std::exception&) { _exit(0); }
                }
                int status = 0;
                check(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
                      "跨进程原路径/符号链接/硬链接绕过数据库排他保护");
            }
        }
        commit_rollback_and_ack_windows(directory);
        combined_ack_and_reservation(directory);
        capacity_and_fairness(directory);
        retention_and_sqlite_faults(directory);
        std::filesystem::remove_all(directory);
        std::cout << "SQLite 稳定身份、事务/恢复、容量、保留、公平性和故障注入测试通过\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "SQLite store 测试失败：" << error.what() << '\n';
        return 1;
    }
}
