#pragma once
#include "gpu_lb.pb.h"
#include <chrono>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

struct MasterRecord {
    gpu::lb::v1::MasterInfo info;
    std::string lease_id;
    std::chrono::steady_clock::time_point last_heartbeat;
    uint64_t last_heartbeat_sequence = 0;
    uint64_t last_resource_sequence = 0;
    uint32_t reserved_slots = 0;
    uint64_t reserved_memory_bytes = 0;
};

class MasterRegistry {
public:
    bool registerMaster(const gpu::lb::v1::MasterInfo&, const std::string&, std::string&);
    bool heartbeat(const std::string&, const std::string&, uint64_t);
    bool updateResources(const gpu::lb::v1::ResourceReportRequest&, const std::string&);
    bool markUnavailable(const std::string&);
    std::optional<MasterRecord> get(const std::string&) const;
    std::vector<MasterRecord> snapshot() const;
    bool reserve(const std::string&, uint32_t, uint64_t);
    void release(const std::string&, uint32_t, uint64_t);
private:
    mutable std::mutex mutex_;
    std::unordered_map<std::string, MasterRecord> masters_;
};
