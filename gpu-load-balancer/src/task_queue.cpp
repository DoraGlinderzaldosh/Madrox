#include "master/task_queue.hpp"
#include <algorithm>

std::vector<gpu::lb::v1::RejectedTask> TaskQueue::enqueue(
    const gpu::lb::v1::AssignTasksRequest& request, std::vector<std::string>& accepted) {
    std::lock_guard lock(mutex_);
    std::vector<gpu::lb::v1::RejectedTask> rejected;
    for (const auto& task : request.subtasks()) {
        gpu::lb::v1::RejectedTask rejection;
        if (task.task_id().empty()) {
            rejection.set_task_id(task.task_id());
            rejection.set_reason("task_id is empty");
            rejected.push_back(rejection);
        } else if (tasks_.contains(task.task_id())) {
            rejection.set_task_id(task.task_id());
            rejection.set_reason("duplicate task_id");
            rejected.push_back(rejection);
        } else {
            Assignment assignment;
            assignment.task = task;
            assignment.assignment_id = request.assignment_id();
            assignment.lease_expiry_ms = request.lease_expiry_ms();
            tasks_.emplace(task.task_id(), std::move(assignment));
            pending_.push_back(task.task_id());
            accepted.push_back(task.task_id());
        }
    }
    return rejected;
}

std::optional<TaskQueue::Assignment> TaskQueue::pull(const std::string& client_id) {
    std::lock_guard lock(mutex_);
    while (!pending_.empty()) {
        auto id = pending_.front();
        pending_.erase(pending_.begin());
        auto it = tasks_.find(id);
        if (it == tasks_.end() || it->second.status != gpu::lb::v1::TASK_STATUS_PENDING) continue;
        it->second.client_id = client_id;
        it->second.status = gpu::lb::v1::TASK_STATUS_ASSIGNED;
        return it->second;
    }
    return std::nullopt;
}

bool TaskQueue::acknowledge(const std::string& client_id, const std::string& task_id,
                            bool accepted, const std::string& reason, std::string& message) {
    std::lock_guard lock(mutex_);
    auto it = tasks_.find(task_id);
    if (it == tasks_.end() || it->second.client_id != client_id ||
        it->second.status != gpu::lb::v1::TASK_STATUS_ASSIGNED) {
        message = "task not assigned to this client";
        return false;
    }
    if (accepted) {
        it->second.status = gpu::lb::v1::TASK_STATUS_RUNNING;
        message = "task acknowledged";
    } else {
        it->second.status = gpu::lb::v1::TASK_STATUS_PENDING;
        it->second.client_id.clear();
        pending_.push_back(task_id);
        message = reason.empty() ? "task rejected and requeued" : reason;
    }
    return true;
}

bool TaskQueue::complete(const std::string& client_id, const std::string& task_id,
                         gpu::lb::v1::TaskStatus status, std::string& message) {
    std::lock_guard lock(mutex_);
    auto it = tasks_.find(task_id);
    if (it == tasks_.end() || it->second.client_id != client_id ||
        it->second.status != gpu::lb::v1::TASK_STATUS_RUNNING) {
        message = "task is not running on this client";
        return false;
    }
    if (status != gpu::lb::v1::TASK_STATUS_COMPLETED && status != gpu::lb::v1::TASK_STATUS_FAILED) {
        message = "result status must be COMPLETED or FAILED";
        return false;
    }
    it->second.status = status;
    message = "result recorded";
    return true;
}

size_t TaskQueue::pendingCount() const {
    std::lock_guard lock(mutex_);
    return pending_.size();
}
