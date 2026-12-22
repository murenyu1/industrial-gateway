#include "gateway/csv.h"

#include <QSaveFile>
#include <QString>
#include <cmath>
#include <iomanip>
#include <locale>
#include <sstream>
#include <stdexcept>

namespace gateway {
namespace {
std::string cell(const nlohmann::json& row, const char* key, bool protect = true)
{
    const auto it = row.find(key);
    if (it == row.end() || it->is_null()) return {};
    std::string value;
    if (it->is_string()) value = it->get<std::string>();
    else if (it->is_number_float()) {
        const double number = it->get<double>();
        if (!std::isfinite(number)) return {};
        std::ostringstream stream; stream.imbue(std::locale::classic());
        stream << std::setprecision(std::numeric_limits<double>::max_digits10) << number;
        value = stream.str();
        protect = false;
    } else { value = it->dump(); protect = false; }
    if (protect && !value.empty() && std::string("=+-@").find(value.front()) != std::string::npos)
        value.insert(value.begin(),'\'');
    if (value.find_first_of(",\"\r\n") != std::string::npos) {
        std::string escaped; escaped.reserve(value.size()+2); escaped.push_back('"');
        for(char ch:value) { escaped.push_back(ch); if(ch=='"') escaped.push_back('"'); }
        escaped.push_back('"'); return escaped;
    }
    return value;
}
std::string line(const nlohmann::json& row,const std::vector<const char*>& columns)
{
    std::string result;
    for(std::size_t i=0;i<columns.size();++i) {
        if(i) result.push_back(',');
        std::string key=columns[i];
        if(key.size()>4&&key.substr(key.size()-4)=="_utc") key.resize(key.size()-4);
        result += cell(row,key.c_str());
    }
    result += "\r\n"; return result;
}
}
std::size_t save_csv(const HistoryPage& page, HistoryKind kind, const std::string& path,
                     const std::shared_ptr<std::atomic_bool>& cancelled)
{
    if(path.empty()) throw std::invalid_argument("CSV目标路径为空");
    if(page.rows.size()>1000) throw std::invalid_argument("CSV冻结页超过1000行");
    static const std::vector<const char*> telemetry={"message_id","device_id","point_id","sampled_at_utc","value","quality","data_type","sequence"};
    static const std::vector<const char*> alarms={"alarm_id","device_id","point_id","kind","occurred_at_utc","recovered_at_utc","trigger_value","recovery_value","quality","recovery_reason"};
    const auto& columns=kind==HistoryKind::Telemetry?telemetry:alarms;
    auto output=std::make_unique<QSaveFile>(QString::fromStdString(path));
    output->setDirectWriteFallback(false);
    if(!output->open(QIODevice::WriteOnly)) throw std::runtime_error("CSV临时文件创建失败："+output->errorString().toStdString());
    auto write=[&](const std::string& value){
        if(cancelled&&cancelled->load()){output->cancelWriting();throw std::runtime_error("CSV导出已取消");}
        const auto expected=static_cast<qint64>(value.size());
        if(output->write(value.data(),expected)!=expected){const auto error=output->errorString().toStdString();output->cancelWriting();throw std::runtime_error("CSV写入失败："+error);}
    };
    write("\xEF\xBB\xBF");
    nlohmann::json heading=nlohmann::json::object();
    for(const auto* column:columns) {
        std::string key=column;
        if(key.size()>4&&key.substr(key.size()-4)=="_utc")key.resize(key.size()-4);
        heading[key]=column;
    }
    write(line(heading,columns));
    for(const auto& row:page.rows) {
        if(!row.is_object()) { output->cancelWriting(); throw std::invalid_argument("CSV冻结记录格式无效"); }
        write(line(row,columns));
    }
    if(cancelled&&cancelled->load()){output->cancelWriting();throw std::runtime_error("CSV导出已取消");}
    if(!output->commit()) throw std::runtime_error("CSV原子保存失败："+output->errorString().toStdString());
    return page.rows.size();
}
} // namespace gateway
