#include "supermaster/master_health_tracker.hpp"
void MasterHealthTracker::expire(std::chrono::seconds timeout) {
    const auto now = std::chrono::steady_clock::now();
    for (const auto& r : registry_.snapshot())
        if (now - r.last_heartbeat > timeout) registry_.markUnavailable(r.info.master_id());
}
