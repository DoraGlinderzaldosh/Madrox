#pragma once
#include "gpu_lb.pb.h"
#include <mutex>
#include <queue>
#include <vector>
#include <unordered_set>
class SubtaskQueue {
public:
    std::vector<std::string> enqueue(const google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask>&);
    bool pop(gpu::lb::v1::Subtask&);
    void requeue(const gpu::lb::v1::Subtask&);
    size_t size() const;
private:
    mutable std::mutex mutex_;
    std::queue<gpu::lb::v1::Subtask> queue_;
    std::unordered_set<std::string> seen_;
};
