#include "gateway/store.h"
#include "sqlite_fault_vfs.h"
#include <sqlite3.h>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <unistd.h>
using namespace gateway;
namespace {void check(bool x,const char*m){if(!x)throw std::runtime_error(m);} }
static nlohmann::json telemetry_state(nlohmann::json snapshot)
{
 // Adding alarm tables legitimately adds pages. Preserve every telemetry row,
 // stable identity, hash, delivery state, count and configured capacity limit.
 snapshot.erase("database_bytes"); snapshot.erase("page_count"); return snapshot;
}
int main(){try{
 std::string pattern="/tmp/m3-store.XXXXXX";check(mkdtemp(pattern.data()),"mkdtemp失败");
 Config config;config.gateway_id="test";config.schema_version=4;config.alarm.enabled=true;config.alarm.rules_hash="hash";
 config.storage.path=pattern+"/test.db";config.storage.busy_timeout_ms=10;
 AlarmEvent event{"id","d","p","high","utc1",{},3,{},"good",{},"hash"};
 {
  Store store(config.storage,config.gateway_id);store.save_alarms({},"hash");store.save_alarms({event},"hash");
  store.save_alarms({event},"hash");check(store.list_alarms(1000).size()==1,"重复插入");
  check(query_alarms(config,1).size()==1,"在线只读查询失败");
  bool rejected=false;try{store.save_alarms({},"changed");}catch(const StoreError&){rejected=true;}check(rejected,"规则变更接受");
  sqlite3* blocker=nullptr;check(sqlite3_open(config.storage.path.c_str(),&blocker)==SQLITE_OK,"锁连接");
  check(sqlite3_exec(blocker,"BEGIN IMMEDIATE",nullptr,nullptr,nullptr)==SQLITE_OK,"加锁失败");
  auto other=event;other.alarm_id="id2";other.point_id="p2";rejected=false;
  try{store.save_alarms({other},"hash");}catch(const StoreError&e){rejected=e.code()==SQLITE_BUSY;}check(rejected,"BUSY未返回");
  sqlite3_exec(blocker,"ROLLBACK",nullptr,nullptr,nullptr);sqlite3_close(blocker);
  check(store.list_alarms(1000).size()==1,"失败事务留下事件");
  event.recovered_at="utc2";event.recovery_value=1.5;event.recovery_reason="threshold_recovered";
  store.save_alarms({event},"hash");check(store.load_active_alarms().empty(),"恢复仍活动");
 }
 {Store store(config.storage,config.gateway_id);store.save_alarms({},"hash");check(store.list_alarms(1000).size()==1,"重启丢事件");}
 // Seed a genuine v1 M2 database with both acknowledged history and pending
 // telemetry. First-time alarm migration must be additive and atomic.
 config.storage.path=pattern+"/migration.db";
 nlohmann::json before;
 auto telemetry=[](int sequence){return nlohmann::json({{"schema_version",2},{"message_type","telemetry"},
  {"gateway_id","test"},{"device_id","d"},{"point_id","p"},{"data_type","float32"},
  {"sequence",sequence},{"sampled_at","2026-11-02T00:00:00Z"},{"value",1.25},
  {"quality","good"},{"device_state","online"}}).dump();};
 {Store store(config.storage,config.gateway_id);auto rows=store.append({telemetry(1),telemetry(2)});
  store.ack(rows[0].id);before=store.snapshot(true);
  check(before["committed"]==2&&before["pending"]==1,"M2迁移夹具未正确建立");}
 {bool fail_migration=true;
  Store store(config.storage,config.gateway_id,[&](const std::string& window){
    if(fail_migration&&window=="alarm_before_commit")throw StoreError(SQLITE_IOERR,"首次告警DDL提交前故障");});
  bool failed=false;try{store.save_alarms({event},"hash");}catch(const StoreError&e){failed=e.code()==SQLITE_IOERR;}
  check(failed&&store.snapshot(true)==before,"首次迁移失败改变遥测身份/内容/状态");
  sqlite3* reader=nullptr;check(sqlite3_open_v2(config.storage.path.c_str(),&reader,SQLITE_OPEN_READONLY,nullptr)==SQLITE_OK,"迁移回滚只读打开失败");
  sqlite3_stmt* statement=nullptr;check(sqlite3_prepare_v2(reader,"SELECT count(*) FROM sqlite_master WHERE name IN('alarm_events','alarm_metadata','alarm_active')",-1,&statement,nullptr)==SQLITE_OK,"迁移表查询失败");
  check(sqlite3_step(statement)==SQLITE_ROW&&sqlite3_column_int(statement,0)==0,"迁移失败残留部分表/索引");
  sqlite3_finalize(statement);sqlite3_close(reader);
  fail_migration=false;store.save_alarms({event},"hash");
  const auto migrated=store.snapshot(true);
  check(telemetry_state(migrated)==telemetry_state(before),"成功迁移改变原遥测");
  std::cout<<"附加迁移页数："<<before["page_count"]<<" -> "<<migrated["page_count"]<<"；原遥测逐字段一致\n";
  check(store.list_alarms(10).size()==1,"成功迁移未保存事件");}
 {Store store(config.storage,config.gateway_id);check(telemetry_state(store.snapshot(true))==telemetry_state(before),"迁移后重开改变M2遥测");
  auto next=store.next();check(next&&next->message_id==before["committed_records"][1]["message_id"],"迁移后旧pending无法按原身份补传");}
 const auto original=config.storage.path;config.storage.path=pattern+"/missing.db";bool rejected=false;
 try{query_alarms(config,10);}catch(const StoreError&){rejected=true;}check(rejected&&!std::filesystem::exists(config.storage.path),"只读查询建库");
 config.storage.path=original;
 const char* vfs=test::register_fault_vfs();config.storage.path=pattern+"/ioerr.db";
 {Store store(config.storage,config.gateway_id,{},vfs);store.save_alarms({},"hash");test::fail_next_write(true);rejected=false;
  try{store.save_alarms({event},"hash");}catch(const StoreError&e){rejected=e.code()==SQLITE_IOERR;}
  test::fail_next_write(false);check(rejected,"IOERR未注入");check(store.list_alarms(1000).empty(),"IOERR留下半事件");}
 config.storage.path=pattern+"/full.db";config.storage.max_bytes=65536;
 {Store store(config.storage,config.gateway_id);store.save_alarms({},"hash");auto big=event;big.quality=std::string(200000,'x');rejected=false;
  try{store.save_alarms({big},"hash");}catch(const StoreError&e){rejected=e.code()==SQLITE_FULL;}
  check(rejected,"FULL未注入");check(store.list_alarms(1000).empty(),"FULL留下半事件");}
 std::cout<<"告警事务、重启、幂等、摘要、只读、BUSY/FULL/IOERR通过；临时证据："<<pattern<<'\n';return 0;
}catch(const std::exception&e){test::fail_next_write(false);std::cerr<<e.what()<<'\n';return 1;}}
