#include <iostream>
#include <memory>
#include <stdexcept>
#include <modbus.h>
#include <MQTTClient.h>
#include <sqlite3.h>

int main()
{
    try {
        std::unique_ptr<modbus_t, decltype(&modbus_free)> context(
            modbus_new_tcp("127.0.0.1", 15020), modbus_free);
        if (!context || modbus_set_slave(context.get(), 1) != 0
            || modbus_set_response_timeout(context.get(), 0, 200000) != 0) {
            throw std::runtime_error("Modbus 上下文配置失败");
        }
        sqlite3* raw = nullptr;
        const int opened = sqlite3_open(":memory:", &raw);
        std::unique_ptr<sqlite3, decltype(&sqlite3_close)> db(raw, sqlite3_close);
        if (opened != SQLITE_OK) { throw std::runtime_error("SQLite 打开失败"); }
        const char* sql = "CREATE TABLE sample(value INTEGER); BEGIN; INSERT INTO sample VALUES(42); COMMIT;"
                          "BEGIN; INSERT INTO sample VALUES(99); ROLLBACK;";
        if (sqlite3_exec(raw, sql, nullptr, nullptr, nullptr) != SQLITE_OK) {
            throw std::runtime_error("SQLite 提交/回滚失败");
        }
        sqlite3_stmt* statement = nullptr;
        const int prepared = sqlite3_prepare_v2(raw, "SELECT count(*), sum(value) FROM sample", -1, &statement, nullptr);
        std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> query(statement, sqlite3_finalize);
        if (prepared != SQLITE_OK || sqlite3_step(statement) != SQLITE_ROW
            || sqlite3_column_int(statement, 0) != 1 || sqlite3_column_int(statement, 1) != 42) {
            throw std::runtime_error("SQLite 事务结果不一致");
        }
        MQTTClient client = nullptr;
        if (MQTTClient_create(&client, "tcp://127.0.0.1:18883", "m0-dependency-test",
                MQTTCLIENT_PERSISTENCE_NONE, nullptr) != MQTTCLIENT_SUCCESS) {
            throw std::runtime_error("Paho 创建失败");
        }
        MQTTClient_destroy(&client);
        std::cout << "Modbus 配置、SQLite 提交/回滚、Paho 生命周期通过；未证明业务功能\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
