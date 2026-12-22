#include "gateway/window.h"
#include "gateway/font_cleanup.h"
#include <QApplication>
#include <QComboBox>
#include <QPushButton>
#include <QTimer>
#include <QDir>
#include <QTableWidget>
#include <QDateTime>
#include <QDateTimeEdit>
#include <QTabWidget>
#include <fstream>
#include <csignal>
#include <iostream>
#include <set>
#include <QEventLoop>
#include <QFile>

namespace {
int pagination_retry(gateway::Config config,const std::string& folder,QApplication& app)
{
    if(!QDir().mkpath(QString::fromStdString(folder)))throw std::runtime_error("分页fixture目录创建失败");
    config.storage.path=folder+"/pagination.db";
    config.devices.clear();config.mqtt_port=18885;config.alarm.enabled=false;
    std::vector<std::string> payloads;
    const auto sampled=QDateTime::currentDateTimeUtc().toString("yyyy-MM-dd'T'HH:mm:ss.zzz'Z'").toStdString();
    for(int i=1;i<=300;++i)payloads.push_back(nlohmann::json({{"schema_version",2},{"message_type","telemetry"},
        {"gateway_id",config.gateway_id},{"device_id","device-a"},{"point_id","u16"},{"data_type","uint16"},
        {"sequence",i},{"sampled_at",sampled},{"value",i},{"quality","good"},{"device_state","online"}}).dump());
    {gateway::Store store(config.storage,config.gateway_id);for(const auto& row:store.append(payloads))store.ack(row.id);}
    gateway::Window window(config);window.show();
    for(auto* timer:window.findChildren<QTimer*>())if(timer->interval()==1000)timer->stop();
    {QEventLoop warmup;QTimer::singleShot(200,&warmup,&QEventLoop::quit);warmup.exec();}
    auto wait=[&]{
        QEventLoop loop;QTimer poll;poll.setInterval(10);
        QObject::connect(&poll,&QTimer::timeout,&loop,[&]{if(!window.diagnostics()["query_busy"].get<bool>())loop.quit();});
        poll.start();QTimer::singleShot(3000,&loop,&QEventLoop::quit);loop.exec();
        if(window.diagnostics()["query_busy"].get<bool>())throw std::runtime_error("分页请求超时");
    };
    auto click=[&](const char* name){window.findChild<QPushButton*>(name)->click();wait();};
    auto require=[](bool condition,const char* message){if(!condition)throw std::runtime_error(message);};
    const auto database=QString::fromStdString(config.storage.path),hidden=database+".hidden";
    nlohmann::json trace=nlohmann::json::object();
    click("search");auto first=window.diagnostics();trace["first_page"]=first;
    require(first["page_index"]==0&&first["history"].size()==100&&first["history"][0]["sequence"]==1,"第一页fixture错误");
    require(QFile::rename(database,hidden),"fixture缺库注入失败");
    click("next");auto failed_next=window.diagnostics();trace["failed_next"]=failed_next;
    require(failed_next["page_index"]==0&&failed_next["history"]==first["history"]&&failed_next["next_id"]==first["next_id"],"下一页失败改变已显示页或游标");
    require(QFile::rename(hidden,database),"fixture恢复失败");
    click("next");auto second=window.diagnostics();trace["next_after_failure"]=second;
    require(second["page_index"]==1&&second["history"][0]["sequence"]==101,"下一页恢复重试错位");
    require(QFile::rename(database,hidden),"上一页缺库注入失败");
    click("previous");auto failed_previous=window.diagnostics();trace["failed_previous"]=failed_previous;
    require(failed_previous["page_index"]==1&&failed_previous["history"]==second["history"],"上一页失败改变已显示页");
    require(QFile::rename(hidden,database),"上一页fixture恢复失败");
    click("previous");auto previous=window.diagnostics();trace["previous_after_retry"]=previous;
    require(previous["page_index"]==0&&previous["history"]==first["history"],"失败重试后上一页重复");
    click("next");click("next");auto third=window.diagnostics();trace["third_page"]=third;
    require(third["page_index"]==2&&third["history"][0]["sequence"]==201,"第三页游标错误");
    require(QFile::rename(database,hidden),"重新查询缺库注入失败");
    click("search");auto failed_reset=window.diagnostics();trace["failed_reset"]=failed_reset;
    require(failed_reset["page_index"]==2&&failed_reset["history"]==third["history"],"重新查询失败丢失已显示页");
    require(QFile::rename(hidden,database),"重新查询fixture恢复失败");
    click("previous");require(window.diagnostics()["history"]==second["history"],"重新查询失败破坏导航历史");
    click("search");require(window.diagnostics()["history"]==first["history"],"重新查询成功未重置第一页");
    require(!window.diagnostics()["snapshot"]["fatal"].get<bool>(),"分页fixture后台核心异常");
    window.close();QTimer::singleShot(5000,&app,&QApplication::quit);app.exec();
    require(window.exit_code()==0,"分页fixture核心未正常退出");
    trace["status"]="PASS";trace["core_exit_code"]=window.exit_code();
    std::ofstream(folder+"/pagination-retry.json")<<trace.dump(2)<<'\n';
    std::cout<<"分页下一页/上一页/重新查询失败均保留显示与游标，恢复重试和往返无重复；core_exit=0\n";
    return 0;
}
}

// Separate automation executable exercises the production window and controls.
// Arguments: config evidence-dir duration-seconds [stop-file].
int run_gui(int argc,char** argv){
    QApplication app(argc,argv);std::signal(SIGPIPE,SIG_IGN);
    if(argc<4)return 2;
    try{
        if(argc==4&&std::string(argv[1])=="--pagination-retry")
            return pagination_retry(gateway::load_config(argv[2]),argv[3],app);
        auto config=gateway::load_config(argv[1]);const std::string folder=argv[2];
        {
            gateway::Runtime unstarted(config);const auto initial=unstarted.snapshot();std::size_t expected=0;
            for(const auto& device:config.devices)expected+=device.points.size();
            if(initial["points"].size()!=expected)throw std::runtime_error("未采样时未列出全部配置点位");
            for(const auto& point:initial["points"])
                if(!point["value"].is_null()||!point["sampled_at"].is_null()||point["quality"]!="no_sample")
                    throw std::runtime_error("未采样点位被显示为有效数据");
        }
        if(!QDir().mkpath(QString::fromStdString(folder)))return 1;
        const double duration=std::stod(argv[3]);
        gateway::Window window(config);window.show();
        std::ofstream output(folder+"/gui-observations.jsonl");
        const auto start=std::chrono::steady_clock::now();auto previous=start;
        QTimer timer;timer.setInterval(50);int ticks=0,exports=0;bool requested=false;
        bool expect_export_failure=false,failed=false;
        const auto failure_path=folder+"/missing/failure.csv";
        std::set<int> captured_views;
        QObject::connect(&timer,&QTimer::timeout,&window,[&]{
            const auto now=std::chrono::steady_clock::now();
            const double elapsed=std::chrono::duration<double>(now-start).count();
            auto d=window.diagnostics();d["elapsed"]=elapsed;
            const int current_view=window.findChild<QTabWidget*>("views")->currentIndex();
            d["selected_view"]=current_view;
            if(elapsed>=2&&captured_views.insert(current_view).second)
                window.grab().save(QString::fromStdString(folder+"/qt-render-view-"+std::to_string(current_view)+".png"));
            d["observed_utc_ms"]=QDateTime::currentDateTimeUtc().toMSecsSinceEpoch();
            for(const auto& name:{"live","alarms","history"}){
                auto* table=window.findChild<QTableWidget*>(name);auto cells=nlohmann::json::array();
                for(int i=0;i<table->rowCount();++i){auto row=nlohmann::json::object();for(int j=0;j<table->columnCount();++j){
                    const auto* heading=table->horizontalHeaderItem(j);const auto* cell=table->item(i,j);
                    if(heading&&cell)row[heading->text().toStdString()]=cell->text().toStdString();
                }cells.push_back(std::move(row));}d[std::string(name)+"_cells"]=std::move(cells);
            }
            d["heartbeat_ms"]=std::chrono::duration<double,std::milli>(now-previous).count();previous=now;
            if(expect_export_failure&&!d["export_busy"].get<bool>()){
                d["export_failure_checked"]=true;
                d["export_failure_path"]=failure_path;
                if(d["message"].get<std::string>().find(failure_path)==std::string::npos){
                    d["error"]="CSV失败提示缺少目标路径";failed=true;window.close();
                }
                expect_export_failure=false;
            }
            if(ticks%20==0 && !d["closing"].get<bool>()){
                const auto before=std::chrono::steady_clock::now();
                const int step=(ticks/20)%8;
                window.findChild<QTabWidget*>("views")->setCurrentIndex(step==0||step==7?0:step==4?1:2);
                std::string action="query";
                if(step==6&&!d["export_busy"].get<bool>()){
                    window.export_page(failure_path);expect_export_failure=true;action="expected-export-failure";
                }
                else if(step==2){for(int i=0;i<4;++i)window.findChild<QPushButton*>("next")->click();action="next";}
                else if(step==3){for(int i=0;i<4;++i)window.findChild<QPushButton*>("previous")->click();action="previous";}
                else{
                    if(step==4){auto* kind=window.findChild<QComboBox*>("kind");kind->setCurrentIndex(1-kind->currentIndex());}
                    if(step==0){auto* device=window.findChild<QComboBox*>("device");device->setCurrentIndex((device->currentIndex()+1)%device->count());}
                    if(step==1){auto* point=window.findChild<QComboBox*>("point");if(point->count()>1)point->setCurrentIndex((point->currentIndex()+1)%point->count());}
                    if(step==7){window.findChild<QDateTimeEdit*>("from")->setDateTime(QDateTime::currentDateTimeUtc().addSecs(-3));}
                    window.findChild<QPushButton*>("search")->click();
                }
                requested=action!="expected-export-failure";d["action"]=action;d["action_ms"]=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-before).count();
            }else if(requested&&!d["query_busy"].get<bool>()&&!d["history"].empty()&&!d["export_busy"].get<bool>()){
                const auto path=folder+"/page-"+std::to_string(++exports)+".csv";
                std::ofstream frozen(folder+"/page-"+std::to_string(exports)+".json");frozen<<d["history"].dump(2);
                window.export_page(path);requested=false;d["action"]="export";d["path"]=path;
            }
            output<<d.dump()<<'\n';output.flush();++ticks;
            if(elapsed>=duration||(argc>=5&&QFileInfo::exists(QString::fromUtf8(argv[4]))))window.close();
        });
        timer.start();app.exec();return failed?1:window.exit_code();
    }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
}

int main(int argc,char** argv){
    const int result=run_gui(argc,argv);
    const int cleanup_result=gateway::cleanup_font_cache();
    return result==0&&cleanup_result!=0?1:result;
}
