#include "gateway/history.h"
#include "gateway/store.h"
#include <iostream>
#include <stdexcept>
#include <unistd.h>
#include <sqlite3.h>
#include <fstream>
#include <future>
#include <thread>

using namespace gateway;
namespace {
template<class Exception, class Action> void reject(Action action, const char* message)
{
    bool rejected = false;
    try { action(); } catch (const Exception&) { rejected = true; }
    if (!rejected) throw std::runtime_error(message);
}
}
int main(){
 try{
  char folder[]="/tmp/gateway-history.XXXXXX";if(!mkdtemp(folder))throw std::runtime_error("临时目录创建失败");
  Config config;config.gateway_id="history-test";config.schema_version=4;config.alarm.enabled=true;config.alarm.rules_hash="test-rules";
  config.devices.push_back({"dev","127.0.0.1",15020,1,200,{{"p",0,"uint16","AB",1}}});
  config.storage.path=std::string(folder)+"/history.db";
  const auto payload=[](int seq,const char* point){return nlohmann::json({{"schema_version",2},{"message_type","telemetry"},{"gateway_id","history-test"},{"device_id","dev"},{"point_id",point},{"data_type","uint16"},{"sequence",seq},{"sampled_at","2026-11-02T00:00:00.000Z"},{"value",seq},{"quality","good"},{"device_state","online"}}).dump();};
  {Store store(config.storage,config.gateway_id);store.append({payload(1,"p"),payload(2,"other")});store.save_alarms({},"test-rules");store.save_alarms({AlarmEvent{"alarm-1","dev","p","high","2026-11-02T00:00:01.000Z",{},3,{},"good",{},"test-rules"}},"test-rules");}
  HistoryFilter filter;filter.kind=HistoryKind::Telemetry;filter.device_id="dev";filter.point_id="p";filter.start_utc="2026-11-02T00:00:00.000Z";filter.end_utc="2026-11-02T00:00:00.000Z";filter.limit=1;
  const auto frozen=history_upper_id(config,HistoryKind::Telemetry);
  {Store store(config.storage,config.gateway_id);store.append({payload(3,"p")});}
  filter.upper_id=frozen;auto page=query_history(config,filter);
  if(page.rows.size()!=1||page.has_more||page.rows[0].at("sequence")!=1)throw std::runtime_error("遥测点位/闭区间过滤或冻结上限错误");
  filter.device_id="absent";bool rejected=false;try{query_history(config,filter);}catch(const std::invalid_argument&){rejected=true;}if(!rejected)throw std::runtime_error("未知设备过滤被接受");
  filter.device_id="dev";filter.upper_id=0;page=query_history(config,filter);
  if(!page.has_more||page.rows[0]["sequence"]!=1)throw std::runtime_error("首页分页结果错误");
  filter.upper_id=page.upper_id;filter.after_id=page.next_id;page=query_history(config,filter);
  if(page.rows.size()!=1||page.rows[0]["sequence"]!=3||page.has_more)throw std::runtime_error("下一页丢失或重复记录");
  auto cancel=std::make_shared<std::atomic_bool>(true);rejected=false;
  try{query_history(config,filter,cancel);}catch(const StoreError&){rejected=true;}if(!rejected)throw std::runtime_error("已取消查询未被拒绝");
  const auto original=config.storage.path;config.storage.path=std::string(folder)+"/missing.db";rejected=false;
  try{query_history(config,filter);}catch(const StoreError&){rejected=true;}
  if(!rejected||access(config.storage.path.c_str(),F_OK)==0)throw std::runtime_error("只读查询创建了缺失库");config.storage.path=original;
  config.gateway_id="wrong";rejected=false;try{query_history(config,filter);}catch(const StoreError&){rejected=true;}if(!rejected)throw std::runtime_error("网关身份错误未拒绝");config.gateway_id="history-test";
  filter.start_utc="bad-time";rejected=false;try{query_history(config,filter);}catch(const std::invalid_argument&){rejected=true;}if(!rejected)throw std::runtime_error("非法时间未拒绝");
  filter={};filter.kind=HistoryKind::Alarms;filter.active=true;filter.upper_id=history_upper_id(config,HistoryKind::Alarms);
  page=query_history(config,filter);if(page.rows.size()!=1||page.rows[0].at("alarm_id")!="alarm-1")throw std::runtime_error("活动异常只读查询失败");
  config.alarm.rules_hash="wrong";rejected=false;try{query_history(config,filter);}catch(const StoreError&){rejected=true;}if(!rejected)throw std::runtime_error("规则摘要不匹配未拒绝");
  config.alarm.rules_hash="test-rules";
  filter.active=false;
  if(!query_history(config,filter).rows.empty())throw std::runtime_error("恢复状态过滤错误");
  filter={};filter.limit=1000;
  if(query_history(config,filter).rows.size()!=3)throw std::runtime_error("limit上限或全设备查询错误");
  for(const auto limit:{0U,1001U}){
      filter.limit=limit;
      reject<std::invalid_argument>([&]{query_history(config,filter);},"非法limit被接受");
  }
  filter={};filter.point_id="p";
  reject<std::invalid_argument>([&]{query_history(config,filter);},"无设备点位过滤被接受");
  filter.device_id="dev";filter.point_id="wrong";
  reject<std::invalid_argument>([&]{query_history(config,filter);},"未知点位被接受");
  filter={};filter.start_utc="2026-11-03T00:00:00.000Z";filter.end_utc="2026-11-02T00:00:00.000Z";
  reject<std::invalid_argument>([&]{query_history(config,filter);},"反向时间被接受");
  filter.start_utc=filter.end_utc="2025-11-02T00:00:00.000Z";
  if(!query_history(config,filter).rows.empty())throw std::runtime_error("空时间范围返回记录");
  filter={};config.storage.path=std::string(folder)+"/bad.db";
  {std::ofstream bad(config.storage.path);bad<<"not a sqlite database";}
  reject<StoreError>([&]{query_history(config,filter);},"坏库未拒绝");
  config.storage.path=original;
  sqlite3* handle=nullptr;
  if(sqlite3_open(original.c_str(),&handle)!=SQLITE_OK)throw std::runtime_error("锁测试连接失败");
  std::unique_ptr<sqlite3,decltype(&sqlite3_close)> locked(handle,sqlite3_close);
  if(sqlite3_exec(handle,"BEGIN EXCLUSIVE",nullptr,nullptr,nullptr)!=SQLITE_OK)
      throw std::runtime_error("排他锁注入失败");
  cancel=std::make_shared<std::atomic_bool>(false);
  auto cancel_job=std::async(std::launch::async,[cancel]{
      std::this_thread::sleep_for(std::chrono::milliseconds(30));cancel->store(true);
  });
  auto started=std::chrono::steady_clock::now();
  reject<StoreError>([&]{query_history(config,filter,cancel);},"锁等待未响应取消");
  cancel_job.get();
  const auto cancel_ms=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-started).count();
  if(cancel_ms>=500)throw std::runtime_error("锁等待取消超过500ms");
  started=std::chrono::steady_clock::now();
  reject<StoreError>([&]{query_history(config,filter);},"锁等待未按截止失败");
  const auto deadline_ms=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-started).count();
  // Error response includes the 5ms busy-handler quantum and process scheduling.
  if(deadline_ms<1800||deadline_ms>=2200)throw std::runtime_error("两秒截止没有约束锁等待");
  if(sqlite3_exec(handle,"ROLLBACK",nullptr,nullptr,nullptr)!=SQLITE_OK)throw std::runtime_error("锁释放失败");
  if(query_history(config,filter).rows.size()!=3)throw std::runtime_error("取消或超时破坏了数据库");
  std::cout<<"历史过滤/分页/身份/缺坏库/锁取消/截止通过；cancel_ms="<<cancel_ms<<" deadline_ms="<<deadline_ms<<'\n';return 0;
 }catch(const std::exception& error){std::cerr<<error.what()<<'\n';return 1;}
}
