#include "gateway/history.h"
#include "gateway/store.h"

#include <sqlite3.h>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>
#include <QDateTime>
#include <thread>

namespace gateway {
namespace {
using Cancel = std::shared_ptr<std::atomic_bool>;
struct Db {
    sqlite3* value = nullptr;
    Db() = default;
    Db(const Db&) = delete;
    Db& operator=(const Db&) = delete;
    Db(Db&& other) noexcept : value(std::exchange(other.value,nullptr)) {}
    Db& operator=(Db&& other) noexcept { if(this!=&other){if(value)sqlite3_close_v2(value);value=std::exchange(other.value,nullptr);}return *this; }
    ~Db() { if (value) sqlite3_close_v2(value); }
};
struct Query {
    sqlite3_stmt* value = nullptr;
    Query() = default;
    Query(const Query&) = delete;
    Query& operator=(const Query&) = delete;
    Query(Query&& other) noexcept : value(std::exchange(other.value,nullptr)) {}
    Query& operator=(Query&& other) noexcept { if(this!=&other){if(value)sqlite3_finalize(value);value=std::exchange(other.value,nullptr);}return *this; }
    ~Query() { if (value) sqlite3_finalize(value); }
};
struct Deadline { std::chrono::steady_clock::time_point at; Cancel cancelled; };
int progress(void* opaque)
{
    const auto* deadline = static_cast<Deadline*>(opaque);
    return (deadline->cancelled && deadline->cancelled->load())
        || std::chrono::steady_clock::now() >= deadline->at;
}
int busy(void* opaque, int) {
    if(progress(opaque))return 0;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    return !progress(opaque);
}
[[noreturn]] void fail(sqlite3* db, int code, const char* action)
{
    throw StoreError(code, std::string(action) + ": " + (db ? sqlite3_errmsg(db) : "SQLite"));
}
void check_cancel(const Cancel& cancel)
{
    if (cancel && cancel->load()) throw StoreError(SQLITE_INTERRUPT, "历史查询已取消");
}
Db open(const Config& config, HistoryKind, const Cancel& cancelled, Deadline& deadline)
{
    check_cancel(cancelled);
    Db db;
    const int rc = sqlite3_open_v2(config.storage.path.c_str(), &db.value,
        SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX, nullptr);
    if (rc != SQLITE_OK) fail(db.value, rc, "只读历史数据库打开失败");
    sqlite3_extended_result_codes(db.value, 1);
    deadline = {std::chrono::steady_clock::now() + std::chrono::seconds(2), cancelled};
    sqlite3_busy_handler(db.value, busy, &deadline);
    sqlite3_progress_handler(db.value, 1000, progress, &deadline);
    if (sqlite3_exec(db.value, "PRAGMA query_only=ON", nullptr, nullptr, nullptr) != SQLITE_OK)
        fail(db.value, sqlite3_errcode(db.value), "设置只读查询失败");
    if (sqlite3_exec(db.value,"BEGIN",nullptr,nullptr,nullptr)!=SQLITE_OK)
        fail(db.value,sqlite3_errcode(db.value),"只读事务启动失败");
    return db;
}
Query prepare(sqlite3* db, const std::string& sql)
{
    Query query;
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &query.value, nullptr) != SQLITE_OK)
        fail(db, sqlite3_errcode(db), "准备历史查询失败");
    return query;
}
void bind_text(sqlite3_stmt* query, int index, const std::string& value)
{
    if (sqlite3_bind_text(query, index, value.c_str(), -1, SQLITE_TRANSIENT) != SQLITE_OK)
        throw StoreError(sqlite3_errcode(sqlite3_db_handle(query)), "绑定历史过滤条件失败");
}
int64_t maximum(sqlite3* db, HistoryKind kind)
{
    const char* sql = kind == HistoryKind::Telemetry
        ? "SELECT coalesce(max(id),0) FROM history" : "SELECT coalesce(max(id),0) FROM alarm_events";
    auto query = prepare(db, sql);
    const int rc = sqlite3_step(query.value);
    if (rc != SQLITE_ROW) fail(db, rc, "读取历史游标失败");
    return sqlite3_column_int64(query.value, 0);
}
void validate_identity(sqlite3* db, const Config& config, HistoryKind kind)
{
    auto identity = prepare(db, "SELECT value FROM metadata WHERE key='gateway_id'");
    int rc = sqlite3_step(identity.value);
    if (rc != SQLITE_ROW || reinterpret_cast<const char*>(sqlite3_column_text(identity.value, 0)) != config.gateway_id)
        throw StoreError(SQLITE_MISMATCH, "只读查询gateway_id不匹配");
    if (config.alarm.enabled || kind == HistoryKind::Alarms) {
        if (!config.alarm.enabled) throw StoreError(SQLITE_MISMATCH, "当前配置未启用异常规则");
        auto rules = prepare(db, "SELECT value FROM alarm_metadata WHERE key='rules_hash'");
        rc = sqlite3_step(rules.value);
        if (rc != SQLITE_ROW || reinterpret_cast<const char*>(sqlite3_column_text(rules.value, 0)) != config.alarm.rules_hash)
            throw StoreError(SQLITE_MISMATCH, "只读查询异常规则摘要不匹配");
    }
}
void validate_filter(const Config& config, const HistoryFilter& f)
{
    if (f.limit < 1 || f.limit > 1000 || f.after_id < 0 || f.upper_id < 0)
        throw std::invalid_argument("历史分页游标或limit无效");
    for(const auto& text:{f.start_utc,f.end_utc})if(!text.empty()) {
        const auto date=QDateTime::fromString(QString::fromStdString(text),Qt::ISODateWithMs);
        if(!date.isValid()||date.toUTC().toString("yyyy-MM-dd'T'HH:mm:ss.zzz'Z'").toStdString()!=text)
            throw std::invalid_argument("历史时间必须为UTC毫秒ISO8601格式");
    }
    if (!f.start_utc.empty() && !f.end_utc.empty() && f.start_utc > f.end_utc)
        throw std::invalid_argument("历史时间起点晚于终点");
    if (f.device_id.empty() && !f.point_id.empty()) throw std::invalid_argument("选择点位时必须同时选择设备");
    if (!f.device_id.empty()) {
        const auto device = std::find_if(config.devices.begin(), config.devices.end(), [&](const Device& row) { return row.id == f.device_id; });
        if (device == config.devices.end()) throw std::invalid_argument("历史设备不属于当前配置");
        if (!f.point_id.empty() && std::none_of(device->points.begin(), device->points.end(), [&](const Point& point) { return point.id == f.point_id; }))
            throw std::invalid_argument("历史点位不属于所选设备");
    }
    if (f.kind == HistoryKind::Telemetry && f.active) throw std::invalid_argument("遥测历史不支持活动状态过滤");
}
int step(sqlite3* db, sqlite3_stmt* query)
{
    const int rc = sqlite3_step(query);
    if (rc != SQLITE_ROW && rc != SQLITE_DONE) fail(db, rc, "读取历史记录失败");
    return rc;
}
}

int64_t history_upper_id(const Config& config, HistoryKind kind, const Cancel& cancelled)
{
    Deadline deadline{};
    auto db = open(config, kind, cancelled, deadline);
    validate_identity(db.value, config, kind);
    return maximum(db.value, kind);
}

HistoryPage query_history(const Config& config, const HistoryFilter& filter, const Cancel& cancelled)
{
    validate_filter(config, filter);
    check_cancel(cancelled);
    Deadline deadline{};
    auto db = open(config, filter.kind, cancelled, deadline);
    validate_identity(db.value, config, filter.kind);
    HistoryPage result;
    result.upper_id = filter.upper_id == 0 ? maximum(db.value, filter.kind) : filter.upper_id;
    if (filter.after_id > result.upper_id) throw std::invalid_argument("历史游标超过冻结上限");
    const std::size_t take = filter.limit + 1;
    Query query;
    if (filter.kind == HistoryKind::Telemetry) {
        query = prepare(db.value, R"SQL(SELECT h.id,h.payload FROM history h
JOIN ledger l ON l.id=h.id WHERE h.id>?1 AND h.id<=?2
AND (?3='' OR json_extract(h.payload,'$.device_id')=?3)
AND (?4='' OR json_extract(h.payload,'$.point_id')=?4)
AND (?5='' OR json_extract(h.payload,'$.sampled_at')>=?5)
AND (?6='' OR json_extract(h.payload,'$.sampled_at')<=?6)
ORDER BY h.id LIMIT ?7)SQL");
        sqlite3_bind_int64(query.value,1,filter.after_id); sqlite3_bind_int64(query.value,2,result.upper_id);
        bind_text(query.value,3,filter.device_id); bind_text(query.value,4,filter.point_id);
        bind_text(query.value,5,filter.start_utc); bind_text(query.value,6,filter.end_utc);
        sqlite3_bind_int64(query.value,7,static_cast<int64_t>(take));
    } else {
        query = prepare(db.value, R"SQL(SELECT id,payload FROM alarm_events WHERE id>?1 AND id<=?2
AND (?3='' OR device_id=?3) AND (?4='' OR point_id=?4)
AND (?5='' OR json_extract(payload,'$.occurred_at')>=?5)
AND (?6='' OR json_extract(payload,'$.occurred_at')<=?6)
AND (?7<0 OR active=?7) ORDER BY id LIMIT ?8)SQL");
        sqlite3_bind_int64(query.value,1,filter.after_id); sqlite3_bind_int64(query.value,2,result.upper_id);
        bind_text(query.value,3,filter.device_id); bind_text(query.value,4,filter.point_id);
        bind_text(query.value,5,filter.start_utc); bind_text(query.value,6,filter.end_utc);
        sqlite3_bind_int(query.value,7,filter.active ? (*filter.active ? 1 : 0) : -1);
        sqlite3_bind_int64(query.value,8,static_cast<int64_t>(take));
    }
    while (step(db.value,query.value)==SQLITE_ROW) {
        check_cancel(cancelled);
        if(progress(&deadline))throw StoreError(SQLITE_INTERRUPT,"历史查询超过2秒或已取消");
        if(result.rows.size()==filter.limit){result.has_more=true;break;}
        const auto* raw=reinterpret_cast<const char*>(sqlite3_column_text(query.value,1));
        if (!raw) throw StoreError(SQLITE_CORRUPT,"历史payload为空");
        result.rows.push_back(nlohmann::json::parse(raw));
        result.next_id=sqlite3_column_int64(query.value,0);
    }
    if (!result.has_more) result.next_id = result.rows.empty() ? filter.after_id : result.next_id;
    return result;
}
} // namespace gateway
