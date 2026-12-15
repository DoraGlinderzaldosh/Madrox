#include "supermaster/master_selector.hpp"
#include <algorithm>
#include <limits>
std::optional<MasterRecord> MasterSelector::select(const gpu::lb::v1::Subtask& task) const {
    std::optional<MasterRecord> best;
    double best_score = std::numeric_limits<double>::max();
    const uint64_t memory = task.has_requirements() ? task.requirements().minimum_gpu_memory_bytes() : 0;
    for (const auto& r : registry_.snapshot()) {
        if (r.info.status() != gpu::lb::v1::NODE_STATUS_AVAILABLE) continue;
        if (r.info.available_slots() <= r.reserved_slots) continue;
        if (r.info.available_gpu_memory_bytes() < r.reserved_memory_bytes + memory) continue;
        double utilization = std::clamp(r.info.average_gpu_utilization(), 0.0, 100.0);
        double free_slots = static_cast<double>(r.info.available_slots() - r.reserved_slots);
        double score = utilization + 100.0 / (free_slots + 1.0);
        if (score < best_score) { best_score = score; best = r; }
    }
    return best;
}
