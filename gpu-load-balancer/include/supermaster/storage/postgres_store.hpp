#pragma once

#include "gpu_lb.pb.h"
#include <libpq-fe.h>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

class PostgresStore {
public:
    explicit PostgresStore(const std::string& connectionString);
    ~PostgresStore();

    PostgresStore(const PostgresStore&) = delete;
    PostgresStore& operator=(const PostgresStore&) = delete;

    void initialize();
    bool saveMaster(const gpu::lb::v1::MasterInfo& info, const std::string& lease);
    bool updateMasterResources(const gpu::lb::v1::ResourceReportRequest& report);
    bool updateHeartbeat(const std::string& id, const std::string& lease, uint64_t sequence);
    bool markMasterUnavailable(const std::string& id);
    std::pair<uint32_t, uint64_t> masterReservations(const std::string& id);
    std::vector<gpu::lb::v1::Subtask> loadPendingTasks();
    std::vector<std::string> enqueueTasks(const google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask>& tasks);
    bool assignTask(const gpu::lb::v1::Subtask& task, const std::string& masterId,
                    const std::string& assignmentId, uint64_t leaseExpiryMs, uint64_t memoryBytes);
    bool requeueTask(const std::string& taskId, const std::string& masterId,
                     uint64_t memoryBytes);
    std::optional<uint64_t> completeTask(const gpu::lb::v1::ReportTaskCompletionRequest& request);

private:
    PGconn* connection_ = nullptr;
    std::mutex mutex_;
};
