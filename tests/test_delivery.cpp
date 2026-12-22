#include "gateway/publisher.h"
#include <iostream>
#include <stdexcept>

int main()
{
    try {
        gateway::DeliveryTracker tracker;
        auto require = [](bool ok) { if (!ok) { throw std::runtime_error("确认身份或幂等断言失败"); } };
        tracker.begin(1, 1);
        require(!tracker.confirm(0, 1, 7));
        require(!tracker.confirm(1, 0, 7));
        require(!tracker.confirm(1, 1, 0));
        require(tracker.confirm(1, 1, 7)); // callback before publish returns
        require(!tracker.confirm(1, 1, 7)); // duplicate is idempotent
        require(tracker.matches(1, 1, 7));
        require(!tracker.matches(1, 1, 8));
        tracker.begin(2, 2); // token reuse after reconnect
        require(!tracker.matches(2, 2, 7));
        require(!tracker.confirm(1, 1, 7));
        require(!tracker.confirm(2, 1, 7));
        require(tracker.confirm(2, 2, 7));
        require(tracker.matches(2, 2, 7));
        tracker.begin(2, 3);
        require(!tracker.confirm(2, 2, 8));
        require(tracker.confirm(2, 3, 8));
        require(tracker.matches(2, 3, 8));
        std::cout << "重复、过期、连接代次、attempt和token复用确认测试通过\n";
        return 0;
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
