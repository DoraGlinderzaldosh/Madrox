#include <grpcpp/grpcpp.h>
#include "supermaster/supermaster_service.hpp"
#include <chrono>
#include <iostream>
#include <random>

namespace {
uint64_t nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
std::string makeLease(const std::string& id) { return "lease-" + id + "-" + std::to_string(nowMs()); }
}

SupermasterServiceImpl::SupermasterServiceImpl(PostgresStore& store)
    : store_(store), registry_(store), health_(registry_), resources_(registry_), queue_(store), selector_(registry_),
      dispatcher_(&SupermasterServiceImpl::dispatchLoop, this) {}

SupermasterServiceImpl::~SupermasterServiceImpl() {
    running_ = false;
    if (dispatcher_.joinable()) dispatcher_.join();
}

grpc::Status SupermasterServiceImpl::RegisterMaster(grpc::ServerContext*,
    const gpu::lb::v1::RegisterMasterRequest* req, gpu::lb::v1::RegisterMasterResponse* res) {
    if (!req->has_master() || req->master().master_id().empty())
        return {grpc::StatusCode::INVALID_ARGUMENT, "master information required"};
    std::string lease = makeLease(req->master().master_id()), message;
    if (!registry_.registerMaster(req->master(), lease, message)) {
        res->set_accepted(false); res->set_message(message); return grpc::Status::OK;
    }
    res->set_accepted(true);
    res->set_master_id(req->master().master_id());
    res->set_lease_id(lease);
    res->set_heartbeat_interval_ms(3000);
    res->set_message("registered");
    std::cout << "[Supermaster] registered " << req->master().master_id()
              << " endpoint=" << req->master().endpoint() << '\n';
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::MasterHeartbeat(grpc::ServerContext*,
    const gpu::lb::v1::MasterHeartbeatRequest* req, gpu::lb::v1::MasterHeartbeatResponse* res) {
    bool ok = registry_.heartbeat(req->master_id(), req->lease_id(), req->sequence_number());
    res->set_accepted(ok);
    res->set_next_heartbeat_ms(3000);
    res->set_message(ok ? "heartbeat accepted" : "unknown master, invalid lease, or stale sequence");
    if (ok) {
        std::cout << "[Supermaster] heartbeat received from " << req->master_id()
                  << " | sequence=" << req->sequence_number() << '\n';
    } else {
        std::cerr << "[Supermaster] rejected heartbeat from " << req->master_id()
                  << " | sequence=" << req->sequence_number() << '\n';
    }
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::ReportResources(grpc::ServerContext*,
    const gpu::lb::v1::ResourceReportRequest* req, gpu::lb::v1::ResourceReportResponse* res) {
    bool ok = resources_.update(*req, req->lease_id());
    res->set_accepted(ok);
    res->set_message(ok ? "resource report accepted" : "invalid lease or stale resource report");
    if (ok) {
        std::cout << "[Supermaster] resource report received from " << req->master_id()
                  << " | GPU slots=" << req->available_slots() << "/" << req->total_slots()
                  << " | free GPU memory="
                  << req->available_gpu_memory_bytes() / (1024 * 1024)
                  << " MiB | average utilization=" << req->average_gpu_utilization()
                  << "% | connected clients=" << req->connected_clients() << '\n';
    } else {
        std::cerr << "[Supermaster] rejected resource report from " << req->master_id()
                  << " | sequence=" << req->sequence_number() << '\n';
    }
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::ReportTaskCompletion(grpc::ServerContext*,
    const gpu::lb::v1::ReportTaskCompletionRequest* req, gpu::lb::v1::ReportTaskCompletionResponse* res) {
    auto record = registry_.get(req->master_id());
    auto completedMemory = record ? store_.completeTask(*req) : std::nullopt;
    bool ok = completedMemory.has_value();
    if (ok) registry_.release(req->master_id(), 1, *completedMemory);
    res->set_accepted(ok);
    res->set_message(ok ? "completion notification received" : "unknown master");
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::SubmitSubtasks(grpc::ServerContext*,
    const gpu::lb::v1::SubmitSubtasksRequest* req, gpu::lb::v1::SubmitSubtasksResponse* res) {
    auto rejected = queue_.enqueue(req->subtasks());
    res->set_accepted_count(req->subtasks_size() - static_cast<int>(rejected.size()));
    for (const auto& id : rejected) res->add_rejected_task_ids(id);
    res->set_message("subtasks queued");
    return grpc::Status::OK;
}

void SupermasterServiceImpl::dispatchLoop() {
    while (running_) {
        health_.expire(std::chrono::seconds(10));
        gpu::lb::v1::Subtask task;
        if (!queue_.pop(task)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        auto selected = selector_.select(task);
        if (!selected) {
            queue_.requeue(task);
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            continue;
        }
        uint64_t memory = task.has_requirements() ? task.requirements().minimum_gpu_memory_bytes() : 0;
        if (!registry_.reserve(selected->info.master_id(), 1, memory)) {
            queue_.requeue(task);
            continue;
        }
        const std::string assignmentId = "assignment-" + task.task_id();
        const uint64_t leaseExpiry = nowMs() + 30000;
        if (!store_.assignTask(task, selected->info.master_id(), assignmentId, leaseExpiry, memory)) {
            registry_.release(selected->info.master_id(), 1, memory);
            queue_.requeue(task);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        auto channel = grpc::CreateChannel(selected->info.endpoint(), grpc::InsecureChannelCredentials());
        auto stub = gpu::lb::v1::MasterService::NewStub(channel);
        gpu::lb::v1::AssignTasksRequest request;
        request.set_assignment_id(assignmentId);
        request.set_master_id(selected->info.master_id());
        *request.add_subtasks() = task;
        request.set_lease_expiry_ms(leaseExpiry);
        gpu::lb::v1::AssignTasksResponse response;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        auto status = stub->AssignTasks(&context, request, &response);
        bool accepted = status.ok() && response.accepted_task_ids_size() > 0;
        if (!accepted) {
            store_.requeueTask(task.task_id(), selected->info.master_id(), memory);
            registry_.release(selected->info.master_id(), 1, memory);
            queue_.requeue(task);
            std::cerr << "[Supermaster] assignment failed for " << task.task_id()
                      << (status.ok() ? ": rejected" : ": " + status.error_message()) << '\n';
        } else {
            std::cout << "[Supermaster] assigned " << task.task_id()
                      << " to " << selected->info.master_id() << '\n';
        }
    }
}
