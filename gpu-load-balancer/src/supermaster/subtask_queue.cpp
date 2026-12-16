#include "supermaster/subtask_queue.hpp"

SubtaskQueue::SubtaskQueue(PostgresStore& store) : store_(store) {
    for (auto& task : store_.loadPendingTasks()) {
        seen_.insert(task.task_id());
        queue_.push(std::move(task));
    }
}

std::vector<std::string> SubtaskQueue::enqueue(
    const google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask>& tasks) {
    auto rejected = store_.enqueueTasks(tasks);
    std::unordered_set<std::string> rejectedSet(rejected.begin(), rejected.end());
    std::lock_guard lock(mutex_);
    for (const auto& task : tasks) {
        if (!task.task_id().empty() && !rejectedSet.contains(task.task_id()) && seen_.insert(task.task_id()).second)
            queue_.push(task);
    }
    return rejected;
}

bool SubtaskQueue::pop(gpu::lb::v1::Subtask& task) {
    std::lock_guard lock(mutex_);
    if (queue_.empty()) return false;
    task = std::move(queue_.front());
    queue_.pop();
    return true;
}

void SubtaskQueue::requeue(const gpu::lb::v1::Subtask& task) {
    std::lock_guard lock(mutex_);
    queue_.push(task);
}

size_t SubtaskQueue::size() const {
    std::lock_guard lock(mutex_);
    return queue_.size();
}
