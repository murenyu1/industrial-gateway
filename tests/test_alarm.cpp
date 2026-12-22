#include "gateway/alarm.h"
#include <cmath>
#include <iostream>
#include <limits>
#include <stdexcept>
using namespace gateway;
namespace {
void check(bool value, const char* message) { if (!value) throw std::runtime_error(message); }
struct Fixture {
    Config config;
    AlarmTime origin{std::chrono::milliseconds(10000)};
    AlarmEvaluator engine;
    uint64_t sequence = 0;
    static Config setup() {
        Config c; c.gateway_id="test"; c.schema_version=4;
        c.devices.push_back({"d","127.0.0.1",15020,1,200,{{"p",0,"float32","ABCD",1}}});
        c.alarm={true,1000,500,1000,500,2000,3000,500,{{"d","p",0,0.5,1.5,2}},"hash"};
        return c;
    }
    Fixture():config(setup()),engine(config,origin){}
    AlarmTime at(int ms) { return origin + std::chrono::milliseconds(ms); }
    Sample input(int ms, std::optional<double> v, std::string quality="good", bool comm=true) {
        Sample s; s.device_id="d";s.point_id="p";s.sequence=++sequence;s.sampled_steady=at(ms);
        s.value=v;s.quality=quality;s.communication_ok=comm;return s;
    }
    void push(int ms, std::optional<double> v, std::string q="good", bool comm=true) {
        engine=engine.preview(input(ms,v,q,comm),at(ms),ms<1000?"2026-11-02T00:00:01Z":"2026-11-01T23:59:59Z");
    }
    int active(const char* kind) {int n=0;for(const auto&e:engine.active_events())if(e.kind==kind)++n;return n;}
};
}
int main() {
 try {
    { Fixture f; f.push(0,2);f.push(1000,2);check(f.active("high")==0,"相等触发阈值误报");
      f.push(1100,3);f.push(1500,1.25);f.push(1600,3);f.push(2500,3);check(f.active("high")==0,"短时/抖动误报");
      f.push(2600,3);check(f.active("high")==1,"持续高值缺失");auto id=f.engine.active_events()[0].alarm_id;
      f.push(2800,1.5);f.push(3200,1.5);check(f.active("high")==1,"恢复提前");f.push(3300,1.5);
      check(f.active("high")==0,"相等恢复阈值未恢复");check(f.engine.events()[0].alarm_id==id,"恢复ID变化"); }
    { Fixture f;f.push(0,-1);f.push(1000,-1);check(f.active("low")==1,"持续低值缺失");
      f.push(1100,std::nullopt,"read_error",false);f.push(1700,std::nullopt,"read_error",false);
      check(f.active("low")==1&&f.active("high")==0,"读取失败替成0/错误恢复");
      f.push(1800,0.5);f.push(2300,0.5);check(f.active("low")==0,"低值恢复边界错误"); }
    { Fixture f;f.push(0,std::numeric_limits<double>::quiet_NaN(),"invalid_value");
      f.push(1000,std::numeric_limits<double>::infinity(),"invalid_value");
      check(f.active("quality")==1&&f.active("high")==0&&f.active("low")==0,"非有限值判定错误");
      f.push(1200,1.25);f.push(1700,1.25);check(f.active("quality")==0,"质量恢复失败"); }
    { Fixture f;auto s=f.input(0,3);f.engine=f.engine.preview(s,f.at(0),"utc1");
      f.engine=f.engine.preview(s,f.at(1500),"utc2");check(f.active("high")==0,"重复触发");
      s=f.input(1500,3);f.engine=f.engine.preview(s,f.at(1500),"utc3");check(f.active("high")==1,"新样本未触发"); }
    { Fixture f;f.push(0,3);auto expired=f.input(500,3);f.engine=f.engine.preview(expired,f.at(3000),"late");
      check(f.active("high")==0,"过期数值触发");f.engine=f.engine.tick(f.at(3001),"tick");
      check(f.active("stale")==1&&f.active("offline")==1,"过期/离线缺失");
      f.push(3100,std::nullopt,"invalid_value");check(f.active("stale")==0,"新鲜无效样本未恢复stale");
      f.push(3600,1.25);check(f.active("offline")==0,"通信恢复失败"); }
    { Fixture f;f.engine=f.engine.tick(f.at(3000),"tick");check(f.active("offline")==1,"无样本离线缺失");
      f.push(3100,1.25);f.push(3400,std::nullopt,"read_error",false);f.push(3500,1.25);f.push(3800,1.25);
      check(f.active("offline")==1,"恢复计时未因失败重置");f.push(4000,1.25);check(f.active("offline")==0,"离线恢复缺失"); }
    { Fixture f;f.push(0,3);f.push(1000,3);auto active=f.engine.active_events();
      f.engine=AlarmEvaluator(f.config,f.at(10000));f.engine.restore(active);f.push(10000,1.25);
      check(f.active("high")==1,"重启沿用旧计时");f.push(10500,1.25);check(f.active("high")==0,"重启恢复失败"); }
    { Fixture f;f.config.alarm.hold_ms=0;f.config.alarm.recover_ms=0;f.engine=AlarmEvaluator(f.config,f.origin);
      f.push(0,3);check(f.active("high")==1,"零持续时间");f.push(1,1.5);check(f.active("high")==0,"零恢复时间"); }
    { Fixture f;f.push(0,0);f.push(1000,0);check(f.active("low")==0,"相等低触发阈值误报"); }
    { Fixture f;auto s=f.input(0,3);s.sequence=100;f.engine=f.engine.preview(s,f.at(0),"one");
      s=f.input(1000,3);s.sequence=99;f.engine=f.engine.preview(s,f.at(1000),"old-sequence");
      check(f.active("high")==0,"乱序旧序号触发告警");
      s=f.input(500,3);s.sequence=101;f.engine=f.engine.preview(s,f.at(500),"second");
      s=f.input(400,3);s.sequence=102;f.engine=f.engine.preview(s,f.at(1500),"old-steady");
      check(f.active("high")==0,"乱序采集时间触发告警"); }
    { Fixture f;f.config.alarm.hold_ms=0;f.config.alarm.recover_ms=0;f.engine=AlarmEvaluator(f.config,f.origin);
      f.push(0,3);const auto high=f.engine.active_events()[0].alarm_id;f.push(1,-1);
      check(f.active("high")==0&&f.active("low")==1,"同观测上下限转换失败");
      check(f.engine.events().size()==2&&f.engine.events()[0].alarm_id==high
            &&f.engine.events()[0].recovered_at.has_value(),"方向转换丢失原恢复配对"); }
    { Fixture f;f.push(0,3);f.push(500,3);check(f.engine.active_events().empty(),"候选提前激活");
      f.engine=AlarmEvaluator(f.config,f.at(5000));f.engine.restore({});
      f.push(5000,3);f.push(5999,3);check(f.active("high")==0,"重启继承了候选持续时间");
      f.push(6000,3);check(f.active("high")==1,"重启后重新计时未触发"); }
    std::cout<<"状态机边界、抖动、无效/过期、重复、离线、UTC回拨、重启和零时长检查通过\n";return 0;
 } catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}
}
