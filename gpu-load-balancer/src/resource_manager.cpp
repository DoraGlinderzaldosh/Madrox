#include "master/resource_manager.hpp"

gpu::lb::v1::MasterInfo ResourceManager::snapshot(const std::string& id,
    const std::string& endpoint, const std::string& region) const {
    gpu::lb::v1::MasterInfo result;
    result.set_master_id(id);
    result.set_endpoint(endpoint);
    result.set_region(region);

    uint64_t total_memory = 0;
    uint64_t free_memory = 0;
    double utilization_sum = 0.0;
    uint64_t gpu_count = 0;
    uint32_t available_slots = 0;
    uint32_t connected_clients = 0;

    for (const auto& entry : clients_.snapshot()) {
        const auto& client = entry.info;
        if (client.status() == gpu::lb::v1::NODE_STATUS_UNAVAILABLE ||
            client.status() == gpu::lb::v1::NODE_STATUS_FAILED) continue;
        ++connected_clients;
        if (client.status() == gpu::lb::v1::NODE_STATUS_AVAILABLE) ++available_slots;
        for (const auto& gpu : client.gpus()) {
            total_memory += gpu.total_memory_bytes();
            free_memory += gpu.free_memory_bytes();
            utilization_sum += gpu.utilization_percent();
            ++gpu_count;
        }
    }

    result.set_total_slots(gpu_count);
    result.set_available_slots(available_slots);
    result.set_total_gpu_memory_bytes(total_memory);
    result.set_available_gpu_memory_bytes(free_memory);
    result.set_average_gpu_utilization(gpu_count ? utilization_sum / gpu_count : 0.0);
    result.set_connected_clients(connected_clients);
    result.set_status(connected_clients ? gpu::lb::v1::NODE_STATUS_AVAILABLE
                                        : gpu::lb::v1::NODE_STATUS_UNAVAILABLE);
    return result;
}
