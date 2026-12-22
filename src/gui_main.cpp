#include "gateway/window.h"
#include "gateway/font_cleanup.h"
#include <QApplication>
#include <QMessageBox>
#include <csignal>
#include <iostream>
#include <QTimer>
#include <atomic>

namespace {
std::atomic<bool> stopped{false};
static_assert(std::atomic<bool>::is_always_lock_free,"信号标记需要无锁原子");
void on_stop(int){stopped.store(true,std::memory_order_relaxed);}
}

int run_gui(int argc,char** argv){
    QApplication app(argc,argv);std::signal(SIGPIPE,SIG_IGN);
    std::signal(SIGTERM,on_stop);std::signal(SIGINT,on_stop);
    if(argc!=3||std::string(argv[1])!="--config"){std::cerr<<"用法：gateway_gui --config <配置>\n";return 2;}
    try{gateway::Window window(gateway::load_config(argv[2]));window.show();
        QTimer stop_timer;stop_timer.setInterval(50);
        QObject::connect(&stop_timer,&QTimer::timeout,&window,[&]{if(stopped.load(std::memory_order_relaxed))window.close();});
        stop_timer.start();app.exec();return window.exit_code();}
    catch(const std::exception& e){QMessageBox::critical(nullptr,"启动失败",QString::fromUtf8(e.what()));std::cerr<<e.what()<<'\n';return 1;}
}

int main(int argc,char** argv){
    const int result=run_gui(argc,argv);
    const int cleanup_result=gateway::cleanup_font_cache();
    return result==0&&cleanup_result!=0?1:result;
}
