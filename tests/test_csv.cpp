#include "gateway/csv.h"
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>

using namespace gateway;
int main(){
 try{
  char folder[]="/tmp/gateway-csv.XXXXXX";if(!mkdtemp(folder))throw std::runtime_error("临时目录创建失败");
  const std::string path=std::string(folder)+"/page.csv";
  HistoryPage page;page.rows.push_back({{"message_id","id-1"},{"device_id","设备,甲"},{"point_id","p\"1"},{"sampled_at","2026-11-02T00:00:00.123Z"},{"value",1.2345678901234567},{"quality","good"},{"data_type","float32"},{"sequence",1}});
  if(save_csv(page,HistoryKind::Telemetry,path)!=1)throw std::runtime_error("导出行数错误");
  std::ifstream file(path,std::ios::binary);std::string text((std::istreambuf_iterator<char>(file)),{});
  if(text.rfind("\xEF\xBB\xBFmessage_id,device_id",0)!=0||text.find("\r\n")==std::string::npos||text.find("\"设备,甲\"")==std::string::npos||text.find("\"p\"\"1\"")==std::string::npos||text.find("1.2345678901234567")==std::string::npos)throw std::runtime_error("CSV编码、转义或double往返不符");
  page.rows[0]["message_id"]="=1+1";save_csv(page,HistoryKind::Telemetry,path);
  std::ifstream formula(path,std::ios::binary);text.assign(std::istreambuf_iterator<char>(formula),{});
  if(text.find("'=1+1")==std::string::npos)throw std::runtime_error("公式前缀未保护");
  auto cancel=std::make_shared<std::atomic_bool>(true);bool stopped=false;
  try{save_csv(page,HistoryKind::Telemetry,path,cancel);}catch(const std::exception&){stopped=true;}
  if(!stopped)throw std::runtime_error("取消未生效");
  std::ifstream protected_file(path,std::ios::binary);const std::string after((std::istreambuf_iterator<char>(protected_file)),{});
  if(after!=text)throw std::runtime_error("取消覆盖破坏了原文件");
  page.rows[0]["value"]=-1234;page.rows[0]["point_id"]="p\n换行";page.rows[0]["quality"]=nullptr;
  save_csv(page,HistoryKind::Telemetry,path);
  std::ifstream negative(path,std::ios::binary);text.assign(std::istreambuf_iterator<char>(negative),{});
  if(text.find(",-1234,")==std::string::npos||text.find("'-1234")!=std::string::npos||text.find("sampled_at_utc")==std::string::npos)throw std::runtime_error("负整数或UTC列名错误");
  stopped=false;try{save_csv(page,HistoryKind::Telemetry,std::string(folder)+"/missing/page.csv");}catch(const std::exception&){stopped=true;}
  if(!stopped)throw std::runtime_error("写入不存在目录未失败");
  if(text.find("\"p\n换行\"")==std::string::npos||text.find(",-1234,,float32,1\r\n")==std::string::npos)
      throw std::runtime_error("CSV换行或空质量字段错误");
  for(const auto* prefix:{"=1","+1","-1","@sum"}){
      page.rows[0]["message_id"]=prefix;save_csv(page,HistoryKind::Telemetry,path);
      std::ifstream input(path,std::ios::binary);text.assign(std::istreambuf_iterator<char>(input),{});
      if(text.find(std::string("'")+prefix)==std::string::npos)throw std::runtime_error("公式前缀保护不全");
  }
  const auto preserved=text;
  page.rows.push_back("not an object");stopped=false;
  try{save_csv(page,HistoryKind::Telemetry,path);}catch(const std::exception&){stopped=true;}
  std::ifstream invalid(path,std::ios::binary);text.assign(std::istreambuf_iterator<char>(invalid),{});
  if(!stopped||text!=preserved)throw std::runtime_error("临时写入失败破坏了原文件");
  page.rows=nlohmann::json::array();
  if(save_csv(page,HistoryKind::Telemetry,path)!=0)throw std::runtime_error("空页导出失败");
  page.rows.push_back({{"alarm_id","a-1"},{"device_id","dev"},{"point_id","p"},{"kind","high"},
      {"occurred_at","2026-11-02T00:00:00.000Z"},{"recovered_at",nullptr},{"trigger_value",3.0},
      {"recovery_value",nullptr},{"quality","good"},{"recovery_reason",nullptr}});
  save_csv(page,HistoryKind::Alarms,path);
  std::ifstream alarm(path,std::ios::binary);text.assign(std::istreambuf_iterator<char>(alarm),{});
  if(text.find("occurred_at_utc,recovered_at_utc")==std::string::npos||
      text.find("a-1,dev,p,high,2026-11-02T00:00:00.000Z,,3,,good,\r\n")==std::string::npos)
      throw std::runtime_error("异常导出字段或空恢复值错误");
  std::cout<<"CSV冻结页格式与取消测试通过\n";return 0;
 }catch(const std::exception& error){std::cerr<<error.what()<<'\n';return 1;}
}
