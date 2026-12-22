#pragma once
#include "gateway/runtime.h"
#include "gateway/history.h"
#include <QMainWindow>
#include <future>
#include <optional>

class QComboBox; class QDateTimeEdit; class QLabel; class QTableWidget; class QTimer;
namespace gateway {
class Window : public QMainWindow {
public:
    explicit Window(Config config);
    ~Window() override;
    nlohmann::json diagnostics() const;
    void export_page(const std::string& path);
    int exit_code() const { return exit_code_; }
protected:
    void closeEvent(QCloseEvent* event) override;
private:
    Config config_;
    Runtime runtime_;
    std::future<int> core_;
    QComboBox *device_, *point_, *kind_, *active_;
    QDateTimeEdit *from_, *to_;
    QLabel *status_, *message_;
    QTableWidget *live_, *alarms_, *history_;
    QTimer *refresh_, *poll_, *alarm_timer_;
    nlohmann::json shown_;
    nlohmann::json active_shown_=nlohmann::json::array();
    HistoryPage page_;
    HistoryKind page_kind_=HistoryKind::Telemetry;
    std::vector<int64_t> cursors_{0};
    std::size_t page_index_=0;
    int64_t upper_=0;
    uint64_t request_id_=0, flight_id_=0;
    struct QueryRequest {
        HistoryFilter filter;
        std::vector<int64_t> cursors;
        std::size_t index=0;
    };
    std::optional<QueryRequest> pending_, flight_;
    std::future<HistoryPage> query_, alarm_query_;
    std::future<std::size_t> export_;
    std::shared_ptr<std::atomic_bool> query_cancel_, alarm_cancel_, export_cancel_;
    bool closing_=false, ready_to_close_=false;
    int exit_code_=0;
    double query_ms_=0, export_ms_=0;
    std::string export_path_;
    std::chrono::steady_clock::time_point query_start_, export_start_;
    HistoryFilter filter() const;
    void request_history(bool reset, int direction=0);
    void start_query();
    void poll();
    void refresh();
    void request_alarms();
    void reset_filter();
    void fill(QTableWidget* table, const nlohmann::json& rows);
};
}
