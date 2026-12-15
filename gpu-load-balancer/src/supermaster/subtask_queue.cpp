#include "supermaster/subtask_queue.hpp"
#include <unordered_set>
std::vector<std::string> SubtaskQueue::enqueue(const google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask>& tasks) {
    std::lock_guard lock(mutex_);
    std::vector<std::string> rejected;
    for (const auto& task : tasks) {
        if (task.task_id().empty() || !seen_.insert(task.task_id()).second) { rejected.push_back(task.task_id()); continue; }
        queue_.push(task);
    }
    return rejected;
}
bool SubtaskQueue::pop(gpu::lb::v1::Subtask& task) {
    std::lock_guard lock(mutex_);
    if (queue_.empty()) return false;
    task = std::move(queue_.front()); queue_.pop(); return true;
}
void SubtaskQueue::requeue(const gpu::lb::v1::Subtask& task) { std::lock_guard lock(mutex_); queue_.push(task); }
size_t SubtaskQueue::size() const { std::lock_guard lock(mutex_); return queue_.size(); }
