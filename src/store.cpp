#include "gateway/store.h"

#include <QCryptographicHash>
#include <QByteArray>
#include <sqlite3.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <limits>
#include <memory>
#include <sstream>
#include <utility>

namespace gateway {
namespace {
int primary_code(int code) { return code & 0xff; }

class Statement {
public:
    Statement(sqlite3* db, const char* sql) : db_(db)
    {
        const int result = sqlite3_prepare_v2(db, sql, -1, &statement_, nullptr);
        if (result != SQLITE_OK) { throw StoreError(sqlite3_extended_errcode(db), sqlite3_errmsg(db)); }
    }
    ~Statement() { sqlite3_finalize(statement_); }
    Statement(const Statement&) = delete;
    sqlite3_stmt* get() const { return statement_; }
    void text(int index, const std::string& value)
    {
        const int result = sqlite3_bind_text(statement_, index, value.c_str(),
                                             static_cast<int>(value.size()), SQLITE_TRANSIENT);
        if (result != SQLITE_OK) { throw StoreError(sqlite3_extended_errcode(db_), sqlite3_errmsg(db_)); }
    }
    void integer(int index, int64_t value)
    {
        const int result = sqlite3_bind_int64(statement_, index, value);
        if (result != SQLITE_OK) { throw StoreError(sqlite3_extended_errcode(db_), sqlite3_errmsg(db_)); }
    }
    int step()
    {
        const int result = sqlite3_step(statement_);
        if (result != SQLITE_ROW && result != SQLITE_DONE) {
            throw StoreError(sqlite3_extended_errcode(db_), sqlite3_errmsg(db_));
        }
        return result;
    }

private:
    sqlite3* db_;
    sqlite3_stmt* statement_ = nullptr;
};

void execute(sqlite3* db, const std::string& sql)
{
    char* error = nullptr;
    const int result = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &error);
    if (result != SQLITE_OK) {
        const std::string message = error ? error : sqlite3_errmsg(db);
        sqlite3_free(error);
        throw StoreError(sqlite3_extended_errcode(db), message);
    }
}

class Transaction {
public:
    explicit Transaction(sqlite3* db) : db_(db) { execute(db_, "BEGIN IMMEDIATE"); }
    ~Transaction() { if (active_) { sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr); } }
    void commit()
    {
        execute(db_, "COMMIT");
        active_ = false;
    }

private:
    sqlite3* db_;
    bool active_ = true;
};

int64_t scalar(sqlite3* db, const char* sql)
{
    Statement query(db, sql);
    if (query.step() != SQLITE_ROW) { throw StoreError(SQLITE_CORRUPT, "SQL统计查询没有结果"); }
    return sqlite3_column_int64(query.get(), 0);
}

std::string column_text(sqlite3_stmt* statement, int column)
{
    const auto* value = sqlite3_column_text(statement, column);
    const int bytes = sqlite3_column_bytes(statement, column);
    return value ? std::string(reinterpret_cast<const char*>(value), static_cast<std::size_t>(bytes)) : "";
}

std::string random_uuid()
{
    unsigned char bytes[16]{};
    sqlite3_randomness(static_cast<int>(sizeof(bytes)), bytes);
    bytes[6] = static_cast<unsigned char>((bytes[6] & 0x0f) | 0x40);
    bytes[8] = static_cast<unsigned char>((bytes[8] & 0x3f) | 0x80);
    static constexpr char hex[] = "0123456789abcdef";
    std::string id;
    id.reserve(36);
    for (int index = 0; index < 16; ++index) {
        if (index == 4 || index == 6 || index == 8 || index == 10) { id.push_back('-'); }
        id.push_back(hex[bytes[index] >> 4]);
        id.push_back(hex[bytes[index] & 0x0f]);
    }
    return id;
}

std::string sha256(const std::string& payload)
{
    const QByteArray bytes = QCryptographicHash::hash(
        QByteArray(payload.data(), static_cast<qsizetype>(payload.size())),
        QCryptographicHash::Sha256).toHex();
    return std::string(bytes.constData(), static_cast<std::size_t>(bytes.size()));
}

StoredMessage read_message(sqlite3_stmt* row)
{
    StoredMessage message;
    message.id = sqlite3_column_int64(row, 0);
    message.message_id = column_text(row, 1);
    message.payload = column_text(row, 2);
    message.hash = column_text(row, 3);
    return message;
}

nlohmann::json alarm_json(const AlarmEvent& e)
{
    return {{"alarm_id", e.alarm_id}, {"device_id", e.device_id}, {"point_id", e.point_id},
        {"kind", e.kind}, {"occurred_at", e.occurred_at},
        {"recovered_at", e.recovered_at ? nlohmann::json(*e.recovered_at) : nlohmann::json(nullptr)},
        {"trigger_value", e.trigger_value ? nlohmann::json(*e.trigger_value) : nlohmann::json(nullptr)},
        {"recovery_value", e.recovery_value ? nlohmann::json(*e.recovery_value) : nlohmann::json(nullptr)},
        {"quality", e.quality}, {"recovery_reason", e.recovery_reason ? nlohmann::json(*e.recovery_reason) : nlohmann::json(nullptr)},
        {"rule_hash", e.rule_hash}};
}

AlarmEvent read_alarm(const nlohmann::json& j)
{
    AlarmEvent e;
    e.alarm_id = j.at("alarm_id"); e.device_id = j.at("device_id"); e.point_id = j.at("point_id");
    e.kind = j.at("kind"); e.occurred_at = j.at("occurred_at"); e.quality = j.at("quality"); e.rule_hash = j.at("rule_hash");
    if (!j.at("recovered_at").is_null()) e.recovered_at = j.at("recovered_at").get<std::string>();
    if (!j.at("recovery_reason").is_null()) e.recovery_reason = j.at("recovery_reason").get<std::string>();
    if (!j.at("trigger_value").is_null()) e.trigger_value = j.at("trigger_value").get<double>();
    if (!j.at("recovery_value").is_null()) e.recovery_value = j.at("recovery_value").get<double>();
    return e;
}

nlohmann::json alarm_rows(sqlite3* db, std::size_t limit)
{
    if (limit < 1 || limit > 1000) throw std::invalid_argument("告警查询limit必须为1～1000");
    Statement query(db, "SELECT payload FROM alarm_events ORDER BY id LIMIT ?1");
    query.integer(1, static_cast<int64_t>(limit));
    auto rows = nlohmann::json::array();
    while (query.step() == SQLITE_ROW) rows.push_back(nlohmann::json::parse(column_text(query.get(), 0)));
    return rows;
}
} // namespace

StoreError::StoreError(int code, const std::string& message)
    : std::runtime_error("SQLite " + std::to_string(code) + ": " + message), code_(primary_code(code)) {}

struct Store::Impl {
    StorageConfig options;
    std::string gateway_id;
    Hook hook;
    sqlite3* db = nullptr;
    int lock_fd = -1;
    std::string uuid;
    int64_t start_boundary = 0;
    unsigned old_burst = 0;

    Impl(const StorageConfig& value, std::string id, Hook callback, const char* vfs_name)
        : options(value), gateway_id(std::move(id)), hook(std::move(callback))
    {
        if (options.path.empty() || gateway_id.empty() || options.max_pending == 0
            || options.max_pending > static_cast<std::size_t>(std::numeric_limits<int64_t>::max())
            || options.max_history == 0 || options.history_days <= 0 || options.max_bytes < 4096
            || options.busy_timeout_ms < 0) {
            throw std::invalid_argument("SQLite 路径或容量/超时配置无效");
        }
        try {
            // Bind exclusion to the database inode, including symlink aliases.
            lock_fd = open(options.path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, S_IRUSR | S_IWUSR);
            if (lock_fd < 0) {
                throw StoreError(errno == EACCES || errno == EROFS ? SQLITE_READONLY : SQLITE_CANTOPEN,
                    "无法打开数据库文件：" + std::string(std::strerror(errno)));
            }
            struct stat info{};
            if (fstat(lock_fd, &info) != 0 || !S_ISREG(info.st_mode) || info.st_nlink != 1) {
                throw std::runtime_error("数据库必须是单一硬链接的普通文件，避免别名日志歧义");
            }
            if (flock(lock_fd, LOCK_EX | LOCK_NB) != 0) {
                throw std::runtime_error("数据库已由另一网关进程独占");
            }
            const int opened = sqlite3_open_v2(options.path.c_str(), &db,
                SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX, vfs_name);
            if (opened != SQLITE_OK) { fail(opened, "无法打开 SQLite 数据库"); }
            sqlite3_extended_result_codes(db, 1);
            const int timeout = sqlite3_busy_timeout(db, options.busy_timeout_ms);
            if (timeout != SQLITE_OK) { fail(timeout, "设置 SQLite busy_timeout 失败"); }
            execute(db, "PRAGMA page_size=4096");
            execute(db, "PRAGMA journal_mode=DELETE");
            execute(db, "PRAGMA synchronous=FULL");
            execute(db, "PRAGMA foreign_keys=ON");
            verify_pragmas();
            initialize();
            start_boundary = scalar(db, "SELECT coalesce(max(id), 0) FROM ledger");
        } catch (...) {
            release();
            throw;
        }
    }

    ~Impl() { release(); }

    void fail(int code, const std::string& context)
    {
        const int actual = db ? sqlite3_extended_errcode(db) : code;
        throw StoreError(actual ? actual : code,
                         context + (db ? ": " + std::string(sqlite3_errmsg(db)) : ""));
    }

    void release() noexcept
    {
        if (db) { sqlite3_close_v2(db); db = nullptr; }
        if (lock_fd >= 0) { flock(lock_fd, LOCK_UN); close(lock_fd); lock_fd = -1; }
    }

    void verify_pragmas()
    {
        if (scalar(db, "PRAGMA synchronous") != 2 || scalar(db, "PRAGMA foreign_keys") != 1) {
            throw StoreError(SQLITE_ERROR, "SQLite synchronous=FULL/foreign_keys=ON 设置未生效");
        }
        Statement mode(db, "PRAGMA journal_mode");
        if (mode.step() != SQLITE_ROW || column_text(mode.get(), 0) != "delete") {
            throw StoreError(SQLITE_ERROR, "SQLite journal_mode=DELETE 设置未生效");
        }
        const int64_t page_size = scalar(db, "PRAGMA page_size");
        const int64_t max_pages = static_cast<int64_t>(options.max_bytes / static_cast<uint64_t>(page_size));
        if (max_pages < 1) { throw StoreError(SQLITE_FULL, "数据库容量不足一个页面"); }
        Statement limit(db, ("PRAGMA max_page_count=" + std::to_string(max_pages)).c_str());
        if (limit.step() != SQLITE_ROW || sqlite3_column_int64(limit.get(), 0) != max_pages) {
            throw StoreError(SQLITE_FULL, "SQLite max_page_count 容量上限设置失败");
        }
        verified_page_size = page_size;
        verified_max_pages = max_pages;
    }

    void initialize()
    {
        const int64_t version = scalar(db, "PRAGMA user_version");
        if (version != 0 && version != 1) { throw StoreError(SQLITE_SCHEMA, "不支持的 SQLite 数据库版本"); }
        Transaction transaction(db);
        execute(db, "CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL) WITHOUT ROWID");
        execute(db, "CREATE TABLE IF NOT EXISTS ledger(id INTEGER PRIMARY KEY AUTOINCREMENT,message_id TEXT UNIQUE NOT NULL,hash TEXT NOT NULL,acked INTEGER NOT NULL DEFAULT 0 CHECK(acked IN(0,1)))");
        execute(db, "CREATE TABLE IF NOT EXISTS history(id INTEGER PRIMARY KEY,payload TEXT NOT NULL,created_at INTEGER NOT NULL,FOREIGN KEY(id) REFERENCES ledger(id))");
        execute(db, "CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY,state TEXT NOT NULL CHECK(state IN('pending','inflight')),FOREIGN KEY(id) REFERENCES history(id))");
        execute(db, "CREATE INDEX IF NOT EXISTS outbox_state_id ON outbox(state,id)");
        execute(db, "CREATE INDEX IF NOT EXISTS history_created_id ON history(created_at,id)");
        auto metadata = [&](const char* key, const std::string& value) {
            Statement put(db, "INSERT INTO metadata(key,value) VALUES(?1,?2) ON CONFLICT(key) DO NOTHING");
            put.text(1, key); put.text(2, value); put.step();
        };
        metadata("schema_version", "1");
        metadata("gateway_id", gateway_id);
        metadata("database_uuid", random_uuid());
        Statement query(db, "SELECT key,value FROM metadata WHERE key IN('schema_version','gateway_id','database_uuid')");
        bool found_schema = false, found_gateway = false, found_uuid = false;
        while (query.step() == SQLITE_ROW) {
            const auto key = column_text(query.get(), 0);
            const auto value = column_text(query.get(), 1);
            if (key == "schema_version") { found_schema = value == "1"; }
            else if (key == "gateway_id") { found_gateway = true; if (value != gateway_id) { throw StoreError(SQLITE_MISMATCH, "数据库 gateway_id 与配置不一致"); } }
            else if (key == "database_uuid") { found_uuid = true; uuid = value; }
        }
        if (!found_schema || !found_gateway || !found_uuid || uuid.empty()) {
            throw StoreError(SQLITE_CORRUPT, "SQLite 元数据缺失或版本不匹配");
        }
        execute(db, "UPDATE outbox SET state='pending' WHERE state='inflight'");
        transaction.commit();
        execute(db, "PRAGMA user_version=1");
    }

    StoredMessage fetch(sqlite3_stmt* row) const { return read_message(row); }

    void invoke(const std::string& window)
    {
        if (hook) { hook(window); }
    }

    int64_t verified_page_size = 4096;
    int64_t verified_max_pages = 0;
};

Store::Store(const StorageConfig& options, const std::string& gateway_id, Hook hook, const char* vfs)
    : impl_(new Impl(options, gateway_id, std::move(hook), vfs)) {}

Store::~Store() { delete impl_; }

void Store::save_alarms(const std::vector<AlarmEvent>& events, const std::string& rules_hash)
{
    if (rules_hash.empty()) throw std::invalid_argument("告警规则摘要为空");
    Transaction transaction(impl_->db);
    execute(impl_->db, "CREATE TABLE IF NOT EXISTS alarm_metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL) WITHOUT ROWID");
    execute(impl_->db, "CREATE TABLE IF NOT EXISTS alarm_events(id INTEGER PRIMARY KEY AUTOINCREMENT,alarm_id TEXT UNIQUE NOT NULL,device_id TEXT NOT NULL,point_id TEXT NOT NULL,kind TEXT NOT NULL,active INTEGER NOT NULL CHECK(active IN(0,1)),payload TEXT NOT NULL)");
    execute(impl_->db, "CREATE UNIQUE INDEX IF NOT EXISTS alarm_active ON alarm_events(device_id,point_id,kind) WHERE active=1");
    Statement bind(impl_->db, "INSERT INTO alarm_metadata(key,value) VALUES('rules_hash',?1) ON CONFLICT DO NOTHING");
    bind.text(1, rules_hash); bind.step();
    Statement check(impl_->db, "SELECT value FROM alarm_metadata WHERE key='rules_hash'");
    if (check.step() != SQLITE_ROW || column_text(check.get(), 0) != rules_hash)
        throw StoreError(SQLITE_MISMATCH, "告警规则与数据库绑定摘要不一致");
    for (const auto& e : events) {
        if (e.alarm_id.empty() || e.rule_hash != rules_hash) throw StoreError(SQLITE_MISMATCH, "告警身份/摘要无效");
        const auto payload = alarm_json(e);
        Statement old(impl_->db, "SELECT payload FROM alarm_events WHERE alarm_id=?1");
        old.text(1, e.alarm_id);
        if (old.step() == SQLITE_ROW) {
            auto previous = nlohmann::json::parse(column_text(old.get(), 0));
            if (previous == payload) continue;
            auto identity = payload;
            for (const auto* field : {"recovered_at", "recovery_value", "recovery_reason"}) {
                identity.erase(field); previous.erase(field);
            }
            if (identity != previous || !e.recovered_at)
                throw StoreError(SQLITE_MISMATCH, "告警发生身份不可变或已恢复事件重新活动");
            Statement update(impl_->db, "UPDATE alarm_events SET active=0,payload=?1 WHERE alarm_id=?2 AND active=1");
            update.text(1, payload.dump()); update.text(2, e.alarm_id); update.step();
            if (sqlite3_changes(impl_->db) != 1) throw StoreError(SQLITE_MISMATCH, "已恢复事件不可再次修改");
        } else {
            Statement insert(impl_->db, "INSERT INTO alarm_events(alarm_id,device_id,point_id,kind,active,payload) VALUES(?1,?2,?3,?4,?5,?6)");
            insert.text(1, e.alarm_id); insert.text(2, e.device_id); insert.text(3, e.point_id); insert.text(4, e.kind);
            insert.integer(5, e.recovered_at ? 0 : 1); insert.text(6, payload.dump()); insert.step();
        }
    }
    impl_->invoke("alarm_before_commit");
    transaction.commit();
    impl_->invoke("alarm_after_commit");
}

std::vector<AlarmEvent> Store::load_active_alarms() const
{
    Statement query(impl_->db, "SELECT payload FROM alarm_events WHERE active=1 ORDER BY id");
    std::vector<AlarmEvent> rows;
    while (query.step() == SQLITE_ROW) rows.push_back(read_alarm(nlohmann::json::parse(column_text(query.get(), 0))));
    return rows;
}

nlohmann::json Store::list_alarms(std::size_t limit) const { return alarm_rows(impl_->db, limit); }

nlohmann::json query_alarms(const Config& config, std::size_t limit)
{
    if (!config.alarm.enabled || limit < 1 || limit > 1000) throw std::invalid_argument("告警配置或查询limit无效");
    sqlite3* db = nullptr;
    const int opened = sqlite3_open_v2(config.storage.path.c_str(), &db, SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX, nullptr);
    std::unique_ptr<sqlite3, decltype(&sqlite3_close_v2)> guard(db, sqlite3_close_v2);
    if (opened != SQLITE_OK) throw StoreError(opened, "只读告警数据库打开失败");
    sqlite3_busy_timeout(db, config.storage.busy_timeout_ms);
    execute(db, "PRAGMA query_only=ON");
    Statement identity(db, "SELECT value FROM metadata WHERE key='gateway_id'");
    if (identity.step() != SQLITE_ROW || column_text(identity.get(), 0) != config.gateway_id)
        throw StoreError(SQLITE_MISMATCH, "只读查询gateway_id不匹配");
    Statement rules(db, "SELECT value FROM alarm_metadata WHERE key='rules_hash'");
    if (rules.step() != SQLITE_ROW || column_text(rules.get(), 0) != config.alarm.rules_hash)
        throw StoreError(SQLITE_MISMATCH, "只读查询告警规则摘要不匹配");
    return alarm_rows(db, limit);
}

std::vector<StoredMessage> Store::append(const std::vector<std::string>& payloads)
{
    if (payloads.empty()) { return {}; }
    const int64_t pending = scalar(impl_->db, "SELECT count(*) FROM outbox");
    const auto pending_limit = static_cast<uint64_t>(impl_->options.max_pending);
    if (pending < 0 || static_cast<uint64_t>(pending) >= pending_limit
        || payloads.size() > impl_->options.max_pending - static_cast<std::size_t>(pending)) {
        throw StoreError(SQLITE_FULL, "待发缓存达到容量上限，已拒绝整批未持久化样本");
    }
    Transaction transaction(impl_->db);
    std::vector<StoredMessage> result;
    result.reserve(payloads.size());
    Statement insert_ledger(impl_->db, "INSERT INTO ledger(message_id,hash,acked) VALUES(?1,?2,0)");
    Statement insert_history(impl_->db, "INSERT INTO history(id,payload,created_at) VALUES(?1,?2,?3)");
    Statement insert_outbox(impl_->db, "INSERT INTO outbox(id,state) VALUES(?1,'pending')");
    int64_t sequence = scalar(impl_->db, "SELECT coalesce(max(id),0) FROM ledger");
    const auto now = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    for (const auto& source : payloads) {
        nlohmann::json payload;
        try { payload = nlohmann::json::parse(source); }
        catch (const std::exception& error) { throw StoreError(SQLITE_MISMATCH, "样本不是有效 JSON：" + std::string(error.what())); }
        if (!payload.is_object() || payload.value("gateway_id", std::string{}) != impl_->gateway_id
            || payload.value("schema_version", 0) != 2 || payload.contains("message_id")) {
            throw StoreError(SQLITE_MISMATCH, "入库样本必须是本网关的 schema_version=2 JSON 且尚未分配 message_id");
        }
        ++sequence;
        const auto message_id = impl_->uuid + ':' + std::to_string(sequence);
        payload["schema_version"] = 3;
        payload["message_id"] = message_id;
        const auto body = payload.dump();
        const auto hash = sha256(body);
        insert_ledger.text(1, message_id); insert_ledger.text(2, hash); insert_ledger.step();
        const int64_t id = sqlite3_last_insert_rowid(impl_->db);
        insert_history.integer(1, id); insert_history.text(2, body); insert_history.integer(3, now); insert_history.step();
        insert_outbox.integer(1, id); insert_outbox.step();
        for (sqlite3_stmt* statement : {insert_ledger.get(), insert_history.get(), insert_outbox.get()}) {
            if (sqlite3_reset(statement) != SQLITE_OK || sqlite3_clear_bindings(statement) != SQLITE_OK) {
                impl_->fail(sqlite3_extended_errcode(impl_->db), "重置入库语句失败");
            }
        }
        result.push_back({id, message_id, body, hash});
    }
    impl_->invoke("before_commit");
    transaction.commit();
    impl_->invoke("after_commit");
    return result;
}

std::optional<StoredMessage> Store::next()
{
    return advance(std::nullopt);
}

std::optional<StoredMessage> Store::ack_next(int64_t id)
{
    return advance(id);
}

std::optional<StoredMessage> Store::advance(std::optional<int64_t> acknowledged)
{
    Transaction transaction(impl_->db);
    if (acknowledged) {
        Statement state(impl_->db, "SELECT acked FROM ledger WHERE id=?1");
        state.integer(1, *acknowledged);
        if (state.step() != SQLITE_ROW) { throw StoreError(SQLITE_NOTFOUND, "确认引用了未知的消息编号"); }
        if (sqlite3_column_int(state.get(), 0) != 0) { transaction.commit(); return std::nullopt; }
        Statement mark(impl_->db, "UPDATE ledger SET acked=1 WHERE id=?1 AND acked=0");
        mark.integer(1, *acknowledged); mark.step();
        Statement remove(impl_->db, "DELETE FROM outbox WHERE id=?1");
        remove.integer(1, *acknowledged); remove.step();
        if (sqlite3_changes(impl_->db) != 1) { throw StoreError(SQLITE_MISMATCH, "本地确认消息不在 outbox 中"); }
    }
    unsigned next_burst = impl_->old_burst;
    const auto reserve = [&]() -> std::optional<StoredMessage> {
        // start_boundary is the largest durable id observed on process startup.
        const bool old_available = [&] {
            Statement query(impl_->db, "SELECT 1 FROM outbox WHERE id<=?1 ORDER BY id LIMIT 1");
            query.integer(1, impl_->start_boundary);
            return query.step() == SQLITE_ROW;
        }();
        const bool new_available = [&] {
            Statement query(impl_->db, "SELECT 1 FROM outbox WHERE id>?1 ORDER BY id LIMIT 1");
            query.integer(1, impl_->start_boundary);
            return query.step() == SQLITE_ROW;
        }();
        if (!old_available && !new_available) { return std::nullopt; }
        const bool choose_old = old_available && (!new_available || impl_->old_burst < 3);
        Statement query(impl_->db, choose_old
            ? "SELECT h.id,l.message_id,h.payload,l.hash FROM outbox o JOIN history h ON h.id=o.id JOIN ledger l ON l.id=o.id WHERE o.state='pending' AND h.id<=?1 ORDER BY h.id LIMIT 1"
            : "SELECT h.id,l.message_id,h.payload,l.hash FROM outbox o JOIN history h ON h.id=o.id JOIN ledger l ON l.id=o.id WHERE o.state='pending' AND h.id>?1 ORDER BY h.id LIMIT 1");
        query.integer(1, impl_->start_boundary);
        if (query.step() != SQLITE_ROW) { return std::nullopt; }
        auto message = impl_->fetch(query.get());
        Statement update(impl_->db, "UPDATE outbox SET state='inflight' WHERE id=?1 AND state='pending'");
        update.integer(1, message.id); update.step();
        if (sqlite3_changes(impl_->db) != 1) { throw StoreError(SQLITE_BUSY, "待发消息在独占事务中状态意外变化"); }
        if (choose_old) { ++next_burst; }
        else { next_burst = 0; }
        return message;
    };
    auto message = reserve();
    if (acknowledged) { impl_->invoke("before_ack_commit"); }
    transaction.commit();
    impl_->old_burst = next_burst;
    if (acknowledged) { impl_->invoke("after_ack_commit"); }
    return message;
}

void Store::begin_recovery()
{
    impl_->start_boundary = scalar(impl_->db, "SELECT coalesce(max(id),0) FROM ledger");
    impl_->old_burst = 0;
}

void Store::ack(int64_t id)
{
    Transaction transaction(impl_->db);
    Statement state(impl_->db, "SELECT acked FROM ledger WHERE id=?1");
    state.integer(1, id);
    if (state.step() != SQLITE_ROW) { throw StoreError(SQLITE_NOTFOUND, "确认引用了未知的消息编号"); }
    if (sqlite3_column_int(state.get(), 0) != 0) { transaction.commit(); return; }
    Statement mark(impl_->db, "UPDATE ledger SET acked=1 WHERE id=?1 AND acked=0");
    mark.integer(1, id); mark.step();
    Statement remove(impl_->db, "DELETE FROM outbox WHERE id=?1");
    remove.integer(1, id); remove.step();
    if (sqlite3_changes(impl_->db) != 1) { throw StoreError(SQLITE_MISMATCH, "本地确认消息不在 outbox 中"); }
    impl_->invoke("before_ack_commit");
    transaction.commit();
    impl_->invoke("after_ack_commit");
}

void Store::retry(int64_t id)
{
    Transaction transaction(impl_->db);
    Statement update(impl_->db, "UPDATE outbox SET state='pending' WHERE id=?1 AND state='inflight'");
    update.integer(1, id); update.step();
    if (sqlite3_changes(impl_->db) != 1) { throw StoreError(SQLITE_NOTFOUND, "重试消息不在 inflight 状态"); }
    transaction.commit();
}

void Store::prune()
{
    Transaction transaction(impl_->db);
    const auto cutoff = std::chrono::duration_cast<std::chrono::seconds>(
        (std::chrono::system_clock::now() - std::chrono::hours(24LL * impl_->options.history_days)).time_since_epoch()).count();
    Statement remove(impl_->db,
        "DELETE FROM history WHERE id IN (SELECT h.id FROM history h JOIN ledger l ON l.id=h.id "
        "WHERE l.acked=1 AND NOT EXISTS(SELECT 1 FROM outbox o WHERE o.id=h.id) "
        "AND (h.created_at<?1 OR h.id NOT IN(SELECT id FROM history ORDER BY id DESC LIMIT ?2)) LIMIT 128)");
    remove.integer(1, cutoff); remove.integer(2, static_cast<int64_t>(impl_->options.max_history)); remove.step();
    transaction.commit();
}

nlohmann::json Store::snapshot(bool details) const
{
    Transaction transaction(impl_->db);
    nlohmann::json result;
    result["db_uuid"] = impl_->uuid;
    result["gateway_id"] = impl_->gateway_id;
    if (details) {
        result["committed_records"] = nlohmann::json::array();
        Statement rows(impl_->db,
            "SELECT l.id,l.message_id,l.hash,l.acked,coalesce(o.state,'acked') "
            "FROM ledger l LEFT JOIN outbox o ON o.id=l.id ORDER BY l.id");
        while (rows.step() == SQLITE_ROW) {
            result["committed_records"].push_back({{"id", sqlite3_column_int64(rows.get(), 0)},
                {"message_id", column_text(rows.get(), 1)}, {"hash", column_text(rows.get(), 2)},
                {"acked", sqlite3_column_int(rows.get(), 3) != 0}, {"state", column_text(rows.get(), 4)}});
        }
        result["history_records"] = nlohmann::json::array();
        Statement history(impl_->db,
            "SELECT h.id,l.message_id,l.hash,h.payload FROM history h "
            "JOIN ledger l ON l.id=h.id ORDER BY h.id");
        while (history.step() == SQLITE_ROW) {
            result["history_records"].push_back({{"id", sqlite3_column_int64(history.get(), 0)},
                {"message_id", column_text(history.get(), 1)}, {"hash", column_text(history.get(), 2)},
                {"payload", column_text(history.get(), 3)}});
        }
    }
    result["committed"] = scalar(impl_->db, "SELECT count(*) FROM ledger");
    result["acked"] = scalar(impl_->db, "SELECT count(*) FROM ledger WHERE acked=1");
    result["pending"] = scalar(impl_->db, "SELECT count(*) FROM outbox");
    result["inflight_count"] = scalar(impl_->db, "SELECT count(*) FROM outbox WHERE state='inflight'");
    result["history"] = scalar(impl_->db, "SELECT count(*) FROM history");
    result["database_bytes"] = scalar(impl_->db, "SELECT page_count*page_size FROM pragma_page_count,pragma_page_size");
    result["page_size"] = impl_->verified_page_size;
    result["page_count"] = scalar(impl_->db, "PRAGMA page_count");
    result["max_page_count"] = impl_->verified_max_pages;
    result["max_database_bytes"] = impl_->options.max_bytes;
    transaction.commit();
    return result;
}

} // namespace gateway
