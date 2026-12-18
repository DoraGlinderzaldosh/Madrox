#include <grpcpp/grpcpp.h>
#include "supermaster/supermaster_service.hpp"
#include <chrono>
#include <algorithm>
#include <iostream>
#include <random>
#include <unordered_set>

#include <utility>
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
                  << "% | connected clients=" << req->connected_clients()
                  << " | CPU=" << req->available_cpu_cores() << "/" << req->total_cpu_cores()
                  << " | RAM=" << req->available_ram_bytes() / (1024 * 1024)
                  << "/" << req->total_ram_bytes() / (1024 * 1024) << " MiB\n";
    } else {
        std::cerr << "[Supermaster] rejected resource report from " << req->master_id()
                  << " | sequence=" << req->sequence_number() << '\n';
    }
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::ReportTaskCompletion(grpc::ServerContext*,
    const gpu::lb::v1::ReportTaskCompletionRequest* req, gpu::lb::v1::ReportTaskCompletionResponse* res) {
    auto record = registry_.get(req->master_id());
    auto outcome = record ? store_.completeTask(*req) : std::nullopt;
    bool ok = outcome.has_value();
    if (ok && outcome->released) {
        const auto& reservation = outcome->reservation;
        registry_.release(req->master_id(), reservation.slots, reservation.gpu_memory_bytes,
                          reservation.cpu_cores, reservation.ram_bytes,
                          reservation.gpu_client_id, reservation.gpu_device_id);
    }
    res->set_accepted(ok);
    res->set_message(ok ? (outcome->released ? "completion recorded; all reserved resources released"
                                             : "duplicate completion; reservation was already released")
                        : "unknown assignment or invalid completion");
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::ReportTaskRejection(grpc::ServerContext*,
    const gpu::lb::v1::ReportTaskRejectionRequest* req,
    gpu::lb::v1::ReportTaskRejectionResponse* res) {
    auto recovered = store_.rejectTask(*req);
    if (!recovered) {
        res->set_accepted(false);
        res->set_message("unknown task assignment or rejection is not valid");
        return grpc::Status::OK;
    }
    if (recovered->changed) {
        const auto& reservation = recovered->reservation;
        registry_.release(req->master_id(), reservation.slots, reservation.gpu_memory_bytes,
                          reservation.cpu_cores, reservation.ram_bytes,
                          reservation.gpu_client_id, reservation.gpu_device_id);
        auto task = recovered->task;
        task.clear_assigned_gpu_client_id();
        task.clear_assigned_gpu_device_id();
        task.clear_assignment_id();
        queue_.requeue(task);
    }
    res->set_accepted(true);
    res->set_message(recovered->changed ? "rejection recorded; reservation released and task requeued"
                                        : "duplicate rejection; task was already requeued");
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
    constexpr size_t batchLimit = 8;
    struct PreparedTask {
        gpu::lb::v1::Subtask task;
        uint64_t memory = 0;
        uint32_t cpu_cores = 0;
        uint64_t ram_bytes = 0;
        std::string assignment_id;
        std::string gpu_client_id;
        std::string gpu_device_id;
    };

    auto lastReconciliation = std::chrono::steady_clock::now();
    while (running_) {
        health_.expire(std::chrono::seconds(10));
        if (std::chrono::steady_clock::now() - lastReconciliation >= std::chrono::seconds(1)) {
            for (const auto& candidate : store_.loadExpiredAssignments(nowMs())) {
                auto channel = grpc::CreateChannel(candidate.master_endpoint,
                                                   grpc::InsecureChannelCredentials());
                auto masterStub = gpu::lb::v1::MasterService::NewStub(channel);
                gpu::lb::v1::GetAssignmentStatusRequest statusRequest;
                statusRequest.set_master_id(candidate.master_id);
                statusRequest.set_task_id(candidate.task.task_id());
                statusRequest.set_assignment_id(candidate.assignment_id);
                gpu::lb::v1::GetAssignmentStatusResponse statusResponse;
                grpc::ClientContext statusContext;
                statusContext.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                auto status = masterStub->GetAssignmentStatus(&statusContext, statusRequest, &statusResponse);
                if (!status.ok()) {
                    std::cerr << "[Supermaster] cannot reconcile " << candidate.task.task_id()
                              << " because Master " << candidate.master_id << " is unreachable; "
                              << "reservation retained\n";
                    continue;
                }

                std::optional<RecoveredAssignment> recovered;
                if (!statusResponse.found()) {
                    recovered = store_.requeueExpiredAssignment(candidate);
                } else if (statusResponse.status() == gpu::lb::v1::TASK_STATUS_REJECTED) {
                    gpu::lb::v1::ReportTaskRejectionRequest rejection;
                    rejection.set_master_id(candidate.master_id);
                    rejection.set_task_id(candidate.task.task_id());
                    rejection.set_assignment_id(candidate.assignment_id);
                    rejection.set_reason("Master confirmed the assignment was rejected or expired");
                    recovered = store_.rejectTask(rejection);
                    if (recovered && !recovered->changed) recovered.reset();
                } else if (statusResponse.status() == gpu::lb::v1::TASK_STATUS_RUNNING ||
                           statusResponse.status() == gpu::lb::v1::TASK_STATUS_COMPLETED ||
                           statusResponse.status() == gpu::lb::v1::TASK_STATUS_FAILED) {
                    store_.markTaskAccepted(candidate.task.task_id(), candidate.master_id);
                    continue;
                } else {
                    continue;
                }

                if (!recovered) continue;
                const auto& reservation = recovered->reservation;
                registry_.release(recovered->master_id, reservation.slots,
                                  reservation.gpu_memory_bytes, reservation.cpu_cores,
                                  reservation.ram_bytes, reservation.gpu_client_id,
                                  reservation.gpu_device_id);
                recovered->task.clear_assigned_gpu_client_id();
                recovered->task.clear_assigned_gpu_device_id();
                recovered->task.clear_assignment_id();
                queue_.requeue(recovered->task);
                std::cerr << "[Supermaster] reconciled expired unconfirmed assignment for "
                          << recovered->task.task_id() << "\n";
            }
            lastReconciliation = std::chrono::steady_clock::now();
        }
        gpu::lb::v1::Subtask first;
        if (!queue_.pop(first)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }

        auto selected = selector_.select(first);
        if (!selected) {
            queue_.requeue(first);
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            continue;
        }

        const std::string masterId = selected->info.master_id();
        const std::string batchId = "batch-" + std::to_string(nowMs()) + "-" + first.task_id();
        std::vector<PreparedTask> batch;

        auto prepare = [&](const gpu::lb::v1::Subtask& task) {
            auto placedTask = task;
            auto candidate = selector_.select(placedTask);
            if (!candidate || candidate->info.master_id() != masterId) return false;
            const uint64_t memory = placedTask.has_requirements()
                ? placedTask.requirements().minimum_gpu_memory_bytes() : 0;
            const uint32_t cpuCores = placedTask.has_requirements()
                ? placedTask.requirements().minimum_cpu_cores() : 0;
            const uint64_t ramBytes = placedTask.has_requirements()
                ? placedTask.requirements().minimum_ram_bytes() : 0;
            const auto& requirements = placedTask.requirements();
            std::string gpuClientId, gpuDeviceId;
            for (const auto& gpu : candidate->info.gpus()) {
                const auto key = gpu.client_id() + "\n" + gpu.device_id();
                auto reserved = candidate->gpu_reservations.find(key);
                const ResourceReservation used = reserved == candidate->gpu_reservations.end()
                    ? ResourceReservation{} : reserved->second;
                if (!gpu.free_memory_bytes() || used.slots >= 1 ||
                    used.gpu_memory_bytes > gpu.free_memory_bytes() ||
                    memory > gpu.free_memory_bytes() - used.gpu_memory_bytes) continue;
                if (gpu.compute_capability_major() < requirements.minimum_compute_capability_major()) continue;
                if (gpu.compute_capability_major() == requirements.minimum_compute_capability_major() &&
                    gpu.compute_capability_minor() < requirements.minimum_compute_capability_minor()) continue;
                bool backendMatch = requirements.supported_backends_size() == 0;
                for (auto backend : requirements.supported_backends())
                    if (backend == gpu.backend()) backendMatch = true;
                if (!backendMatch) continue;
                gpuClientId = gpu.client_id();
                gpuDeviceId = gpu.device_id();
                break;
            }
            if (gpuDeviceId.empty()) return false;
            placedTask.set_assigned_gpu_client_id(gpuClientId);
            placedTask.set_assigned_gpu_device_id(gpuDeviceId);
            if (!registry_.reserve(masterId, 1, memory, cpuCores, ramBytes, gpuClientId, gpuDeviceId)) return false;
            const std::string assignmentId = batchId + "-" + task.task_id();
            placedTask.set_assignment_id(assignmentId);
            const uint64_t leaseExpiry = nowMs() + 30000;
            if (!store_.assignTask(placedTask, masterId, assignmentId, leaseExpiry, memory, cpuCores,
                                   ramBytes, gpuClientId, gpuDeviceId)) {
                registry_.release(masterId, 1, memory, cpuCores, ramBytes, gpuClientId, gpuDeviceId);
                return false;
            }
            batch.push_back({placedTask, memory, cpuCores, ramBytes, assignmentId, gpuClientId, gpuDeviceId});
            return true;
        };

        if (!prepare(first)) {
            queue_.requeue(first);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }

        const size_t attempts = std::min(batchLimit - 1, queue_.size());
        for (size_t i = 0; i < attempts; ++i) {
            gpu::lb::v1::Subtask next;
            if (!queue_.pop(next)) break;
            if (!prepare(next)) queue_.requeue(next);
        }

        auto channel = grpc::CreateChannel(selected->info.endpoint(), grpc::InsecureChannelCredentials());
        auto stub = gpu::lb::v1::MasterService::NewStub(channel);
        gpu::lb::v1::AssignTasksRequest request;
        request.set_assignment_id(batchId);
        request.set_master_id(masterId);
        request.set_lease_expiry_ms(nowMs() + 30000);
        for (const auto& item : batch) *request.add_subtasks() = item.task;

        gpu::lb::v1::AssignTasksResponse response;
        grpc::Status status;
        for (int attempt = 0; attempt < 3; ++attempt) {
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
            response.Clear();
            status = stub->AssignTasks(&context, request, &response);
            if (status.ok()) break;
            if (attempt < 2) std::this_thread::sleep_for(std::chrono::milliseconds(250));
        }
        if (!status.ok()) {
            std::cerr << "[Supermaster] assignment outcome is uncertain for batch " << batchId
                      << ": " << status.error_message()
                      << "; reservations retained to avoid duplicate execution\n";
            continue;
        }

        std::unordered_set<std::string> accepted;
        for (const auto& id : response.accepted_task_ids()) accepted.insert(id);

        for (const auto& item : batch) {
            if (accepted.contains(item.task.task_id())) {
                store_.markTaskAccepted(item.task.task_id(), masterId);
                std::cout << "[Supermaster] assigned " << item.task.task_id()
                          << " to " << masterId << " (batch " << batchId << ")\n";
                continue;
            }
            const bool rolledBack = store_.requeueTask(item.task.task_id(), masterId, item.memory);
            if (rolledBack) {
                registry_.release(masterId, 1, item.memory, item.cpu_cores, item.ram_bytes,
                                  item.gpu_client_id, item.gpu_device_id);
                auto retry = item.task;
                retry.clear_assigned_gpu_client_id();
                retry.clear_assigned_gpu_device_id();
                retry.clear_assignment_id();
                queue_.requeue(retry);
            }
            std::cerr << "[Supermaster] assignment failed for " << item.task.task_id()
                      << (status.ok() ? ": rejected by Master" : ": " + status.error_message())
                      << (rolledBack ? "; reservation released and task requeued"
                                     : "; assignment was already completed or reconciled") << '\n';
        }
    }
}
