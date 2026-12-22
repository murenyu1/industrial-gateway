#include "gateway/window.h"
#include "gateway/csv.h"
#include <QCloseEvent>
#include <QComboBox>
#include <QDateTimeEdit>
#include <QFileDialog>
#include <QFormLayout>
#include <QHeaderView>
#include <QLabel>
#include <QPushButton>
#include <QTableWidget>
#include <QTabWidget>
#include <QTimer>
#include <QFontDatabase>
#include <QFileInfo>
#include <QVBoxLayout>

namespace gateway {
namespace {
template<class T> bool done(std::future<T>& f) { return f.valid() && f.wait_for(std::chrono::milliseconds(0))==std::future_status::ready; }
std::string utc(QDateTimeEdit* edit) { return edit->dateTime().toUTC().toString("yyyy-MM-dd'T'HH:mm:ss.zzz'Z'").toStdString(); }
QString value(const nlohmann::json& j) { return j.is_null()?QString::fromUtf8("—") : QString::fromStdString(j.is_string()?j.get<std::string>():j.dump()); }
}
Window::Window(Config config):config_(std::move(config)),runtime_(config_)
{
    // WSL may have no CJK fonts. Read an existing host font without installing
    // or copying it; normal Linux systems use their configured font fallback.
    const QString host_font="/mnt/c/Windows/Fonts/msyh.ttc";
    if(QFileInfo::exists(host_font)) {
        const int id=QFontDatabase::addApplicationFont(host_font);
        const auto families=QFontDatabase::applicationFontFamilies(id);
        if(!families.empty())setFont(QFont(families.front(),10));
    }
    setWindowTitle(QString::fromUtf8("工业数据采集与异常监测网关")); resize(1150,760);
    auto* root=new QWidget(this); auto* layout=new QVBoxLayout(root); setCentralWidget(root);
    status_=new QLabel; status_->setObjectName("status"); layout->addWidget(status_);
    auto* form=new QHBoxLayout; layout->addLayout(form);
    device_=new QComboBox; device_->setObjectName("device"); device_->addItem("全部设备","");
    for(const auto& d:config_.devices) device_->addItem(QString::fromStdString(d.id),QString::fromStdString(d.id));
    point_=new QComboBox; point_->setObjectName("point"); point_->addItem("全部点位","");
    kind_=new QComboBox; kind_->setObjectName("kind"); kind_->addItems({"遥测历史","异常历史"});
    active_=new QComboBox; active_->setObjectName("active"); active_->addItems({"全部异常","活动异常","已恢复异常"});
    form->addWidget(device_);form->addWidget(point_);form->addWidget(kind_);form->addWidget(active_);
    auto* dates=new QHBoxLayout; layout->addLayout(dates);
    from_=new QDateTimeEdit(QDateTime::currentDateTimeUtc().addDays(-1)); from_->setObjectName("from");
    to_=new QDateTimeEdit(QDateTime::currentDateTimeUtc().addDays(1)); to_->setObjectName("to");
    for(auto* e:{from_,to_}) { e->setDisplayFormat("yyyy-MM-dd HH:mm:ss.zzz 'UTC'");e->setTimeSpec(Qt::UTC);e->setCalendarPopup(true); dates->addWidget(e); }
    auto* search=new QPushButton("查询");search->setObjectName("search");dates->addWidget(search);
    auto* prev=new QPushButton("上一页");prev->setObjectName("previous"); dates->addWidget(prev);
    auto* next=new QPushButton("下一页");next->setObjectName("next"); dates->addWidget(next);
    auto* save=new QPushButton("导出当前历史页 CSV");save->setObjectName("export"); dates->addWidget(save);
    auto* tabs=new QTabWidget;tabs->setObjectName("views");layout->addWidget(tabs);
    live_=new QTableWidget;live_->setObjectName("live");tabs->addTab(live_,"实时点位（采集观察）");
    alarms_=new QTableWidget;alarms_->setObjectName("alarms");tabs->addTab(alarms_,"已提交活动异常");
    history_=new QTableWidget;history_->setObjectName("history");tabs->addTab(history_,"历史查询");
    message_=new QLabel;message_->setObjectName("message");message_->setWordWrap(true);layout->addWidget(message_);
    layout->addWidget(new QLabel("历史按保留上限清理；分页冻结最大编号，清理可能使后续页减少。CSV 仅导出当前已显示页。时间均为 UTC。"));
    connect(device_,&QComboBox::currentIndexChanged,this,[this] {
        point_->blockSignals(true);point_->clear();point_->addItem("全部点位","");
        for(const auto& d:config_.devices) if(d.id==device_->currentData().toString().toStdString())
            for(const auto& p:d.points)point_->addItem(QString::fromStdString(p.id),QString::fromStdString(p.id));
        point_->blockSignals(false);reset_filter();refresh();
    });
    for(auto* c:{point_,kind_,active_})connect(c,&QComboBox::currentIndexChanged,this,[this]{reset_filter();});
    for(auto* e:{from_,to_})connect(e,&QDateTimeEdit::dateTimeChanged,this,[this]{reset_filter();});
    connect(search,&QPushButton::clicked,this,[this]{request_history(true);});
    connect(prev,&QPushButton::clicked,this,[this]{if(!query_.valid()&&!pending_&&page_index_>0)request_history(false,-1);});
    connect(next,&QPushButton::clicked,this,[this]{if(!query_.valid()&&!pending_&&page_.has_more)request_history(false,1);});
    connect(save,&QPushButton::clicked,this,[this] {
        const auto path=QFileDialog::getSaveFileName(this,"导出当前历史页",QString(),"CSV (*.csv)");
        if(!path.isEmpty())export_page(path.toStdString());
    });
    refresh_=new QTimer(this);refresh_->setInterval(200);connect(refresh_,&QTimer::timeout,this,[this]{refresh();});refresh_->start();
    poll_=new QTimer(this);poll_->setInterval(20);connect(poll_,&QTimer::timeout,this,[this]{poll();});poll_->start();
    alarm_timer_=new QTimer(this);alarm_timer_->setInterval(1000);connect(alarm_timer_,&QTimer::timeout,this,[this]{request_alarms();});alarm_timer_->start();
    core_=std::async(std::launch::async,[this]{return runtime_.run();});
    refresh();
}
Window::~Window(){runtime_.request_stop();}
HistoryFilter Window::filter() const {
    HistoryFilter f;f.kind=kind_->currentIndex()==0?HistoryKind::Telemetry:HistoryKind::Alarms;
    f.device_id=device_->currentData().toString().toStdString();f.point_id=point_->currentData().toString().toStdString();
    f.start_utc=utc(from_);f.end_utc=utc(to_);if(f.kind==HistoryKind::Alarms&&active_->currentIndex())f.active=active_->currentIndex()==1;
    f.after_id=cursors_[page_index_];f.upper_id=upper_;return f;
}
void Window::reset_filter(){
    ++request_id_; if(query_cancel_)query_cancel_->store(true); pending_.reset();
    page_=HistoryPage{};page_kind_=kind_->currentIndex()==0?HistoryKind::Telemetry:HistoryKind::Alarms;
    upper_=0;cursors_={0};page_index_=0;fill(history_,page_.rows);
    message_->setText("过滤条件已变化，请查询。");
}
void Window::request_history(bool reset, int direction){
    if(closing_)return;
    QueryRequest request{filter(),cursors_,page_index_};
    if(reset){request.cursors={0};request.index=0;request.filter.upper_id=0;}
    else if(direction>0){
        if(!page_.has_more)return;
        if(request.cursors.size()==request.index+1)request.cursors.push_back(page_.next_id);
        ++request.index;
    }else if(direction<0){if(request.index==0)return;--request.index;}
    request.filter.after_id=request.cursors[request.index];
    ++request_id_;if(query_cancel_)query_cancel_->store(true);pending_=std::move(request);
    message_->setText("正在后台查询…");start_query();
}
void Window::start_query(){
    if(query_.valid()||!pending_||closing_)return;
    flight_=std::move(pending_);pending_.reset();flight_id_=request_id_;auto f=flight_->filter;
    query_cancel_=std::make_shared<std::atomic_bool>(false);auto cancel=query_cancel_;
    query_start_=std::chrono::steady_clock::now();query_=std::async(std::launch::async,[this,f,cancel]{return query_history(config_,f,cancel);});
}
void Window::request_alarms(){
    if(closing_||alarm_query_.valid())return;
    HistoryFilter f;f.kind=HistoryKind::Alarms;f.active=true;f.limit=1000;
    alarm_cancel_=std::make_shared<std::atomic_bool>(false);auto cancel=alarm_cancel_;
    alarm_query_=std::async(std::launch::async,[this,f,cancel]{return query_history(config_,f,cancel);});
}
void Window::export_page(const std::string& path){
    if(closing_||export_.valid()){message_->setText("导出正在进行或窗口正在关闭");return;}
    auto frozen=page_;auto kind=page_kind_;export_cancel_=std::make_shared<std::atomic_bool>(false);auto cancel=export_cancel_;
    export_path_=path;
    export_start_=std::chrono::steady_clock::now();export_=std::async(std::launch::async,[frozen,kind,path,cancel]{return save_csv(frozen,kind,path,cancel);});
    message_->setText(QString::fromStdString("正在导出："+path));
}
void Window::fill(QTableWidget* table,const nlohmann::json& rows){
    table->setUpdatesEnabled(false);table->clear();table->setRowCount(static_cast<int>(rows.size()));
    if(rows.empty()){table->setColumnCount(0);table->setUpdatesEnabled(true);return;}
    QStringList keys;for(auto it=rows[0].begin();it!=rows[0].end();++it)keys<<QString::fromStdString(it.key());
    table->setColumnCount(keys.size());table->setHorizontalHeaderLabels(keys);
    for(int i=0;i<static_cast<int>(rows.size());++i)for(int j=0;j<keys.size();++j){
        const auto key=keys[j].toStdString();auto* cell=new QTableWidgetItem(rows[i].contains(key)?value(rows[i][key]):QString());
        cell->setFlags(cell->flags()&~Qt::ItemIsEditable);table->setItem(i,j,cell);
    }
    table->horizontalHeader()->setSectionResizeMode(QHeaderView::Interactive);table->setUpdatesEnabled(true);
}
void Window::refresh(){
    shown_=runtime_.snapshot();auto rows=nlohmann::json::array();
    const auto dev=device_->currentData().toString().toStdString();
    for(auto r:shown_["points"])if(dev.empty()||r["device_id"]==dev)rows.push_back(std::move(r));
    fill(live_,rows);
    std::string devices;
    for(auto it=shown_["devices"].begin();it!=shown_["devices"].end();++it){
        if(!devices.empty())devices+="；";
        const auto state=it.value().get<std::string>();
        devices+=it.key()+" "+(state=="online"?"在线":state=="offline"?"离线":"等待响应");
    }
    status_->setText(QString::fromStdString(devices+" | MQTT "+(shown_["mqtt_connected"].get<bool>()?"已连接":"未连接")+
        " | 待发 "+shown_["pending"].dump()+" | 队列 "+shown_["queue_depth"].dump()+
        (shown_["database_near_limit"].get<bool>()?" | 数据库容量接近上限":"")+" | "+shown_["error"].get<std::string>()));
}
void Window::poll(){
    if(done(query_)){
        try{auto result=query_.get();if(flight_id_==request_id_&&!closing_){page_=std::move(result);page_kind_=flight_->filter.kind;upper_=page_.upper_id;
            cursors_=std::move(flight_->cursors);page_index_=flight_->index;fill(history_,page_.rows);
            query_ms_=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-query_start_).count();
            message_->setText(QString("第 %1 页，%2 条；%3；查询 %4 ms").arg(page_index_+1).arg(page_.rows.size()).arg(page_.has_more?"可继续翻页":"已到末页").arg(query_ms_,0,'f',1));}}
        catch(const std::exception& e){if(flight_id_==request_id_&&!closing_)message_->setText(QString::fromUtf8(e.what()));}
        flight_.reset();start_query();
    }
    if(done(alarm_query_)){try{auto p=alarm_query_.get();if(!closing_){active_shown_=p.rows;fill(alarms_,p.rows);}}catch(const std::exception& e){if(!closing_)message_->setText(QString::fromUtf8(e.what()));}}
    if(done(export_)){try{auto count=export_.get();export_ms_=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-export_start_).count();if(!closing_)message_->setText(QString("导出成功：%1 行，%2 ms，%3").arg(count).arg(export_ms_,0,'f',1).arg(QString::fromStdString(export_path_)));}catch(const std::exception& e){if(!closing_)message_->setText(QString::fromStdString(export_path_+"："+e.what()));}}
    if(done(core_)){try{exit_code_=core_.get();}catch(const std::exception& e){exit_code_=1;message_->setText(QString::fromUtf8(e.what()));}if(exit_code_!=0)status_->setText("核心运行失败，请查看错误和日志。");}
    if(closing_&&!core_.valid()&&!query_.valid()&&!alarm_query_.valid()&&!export_.valid()){ready_to_close_=true;close();}
}
void Window::closeEvent(QCloseEvent* event){
    if(ready_to_close_){event->accept();return;}
    event->ignore();if(closing_)return;closing_=true;refresh_->stop();alarm_timer_->stop();pending_.reset();
    for(auto cancel:{query_cancel_,alarm_cancel_,export_cancel_})if(cancel)cancel->store(true);
    runtime_.request_stop();message_->setText("正在停止采集并回收后台任务…");
}
nlohmann::json Window::diagnostics() const {
    return {{"snapshot",shown_},{"history",page_.rows},{"upper_id",page_.upper_id},{"next_id",page_.next_id},
        {"has_more",page_.has_more},{"query_busy",query_.valid()||pending_.has_value()},{"export_busy",export_.valid()},
        {"query_ms",query_ms_},{"export_ms",export_ms_},{"message",message_->text().toStdString()},
        {"active_rows",alarms_->rowCount()},{"active_events",active_shown_},{"closing",closing_},{"request_id",request_id_},
        {"history_kind",page_kind_==HistoryKind::Telemetry?"telemetry":"alarms"},{"page_index",page_index_},
        {"selected_device",device_->currentData().toString().toStdString()},
        {"selected_point",point_->currentData().toString().toStdString()},
        {"selected_start",utc(from_)},{"selected_end",utc(to_)}};
}
}
