#pragma once
#include "gpu_lb.pb.h"
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

class TaskQueue {
public:
    struct Assignment {
        gpu::lb::v1::Subtask task;
        std::string client_id;
        std::string assignment_id;
        uint64_t lease_expiry_ms = 0;
        gpu::lb::v1::TaskStatus status = gpu::lb::v1::TASK_STATUS_PENDING;
    };

    std::vector<gpu::lb::v1::RejectedTask> enqueue(const gpu::lb::v1::AssignTasksRequest& request,
                                                   std::vector<std::string>& accepted);
    std::optional<Assignment> pull(const std::string& client_id);
    bool acknowledge(const std::string& client_id, const std::string& task_id, bool accepted,
                     const std::string& reason, std::string& message);
    bool complete(const std::string& client_id, const std::string& task_id,
                  gpu::lb::v1::TaskStatus status, std::string& message);
    size_t pendingCount() const;

private:
    mutable std::mutex mutex_;
    std::vector<std::string> pending_;
    std::unordered_map<std::string, Assignment> tasks_;
};
