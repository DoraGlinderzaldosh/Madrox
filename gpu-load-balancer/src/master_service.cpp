#include "master/master_service.hpp"
#include <chrono>
#include <iostream>

namespace {
uint64_t nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
}

grpc::Status MasterServiceImpl::AssignTasks(grpc::ServerContext*,
    const gpu::lb::v1::AssignTasksRequest* request, gpu::lb::v1::AssignTasksResponse* response) {
    if (request->master_id().empty()) return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "master_id is required");
    std::vector<std::string> accepted;
    auto rejected = tasks_.enqueue(*request, accepted);
    response->set_assignment_id(request->assignment_id());
    response->set_timestamp_ms(nowMs());
    for (const auto& id : accepted) response->add_accepted_task_ids(id);
    for (const auto& item : rejected) *response->add_rejected_tasks() = item;
    if (rejected.empty()) response->set_status(gpu::lb::v1::ASSIGNMENT_STATUS_ACCEPTED);
    else if (accepted.empty()) response->set_status(gpu::lb::v1::ASSIGNMENT_STATUS_REJECTED);
    else response->set_status(gpu::lb::v1::ASSIGNMENT_STATUS_PARTIAL);
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::RegisterClient(grpc::ServerContext*,
    const gpu::lb::v1::RegisterClientRequest* request, gpu::lb::v1::RegisterClientResponse* response) {
    if (!request->has_client()) return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "client is required");
    const bool ok = clients_.registerClient(request->client());
    response->set_accepted(ok);
    response->set_client_id(request->client().client_id());
    response->set_heartbeat_interval_ms(5000);
    response->set_message(ok ? "registered" : "client_id and at least one GPU are required");
    if (ok) {
        std::cout << "[Master] registered GPU client " << request->client().client_id()
                  << " | GPUs=" << request->client().gpus_size()
                  << " | region=" << request->client().region() << '\n';
    } else {
        std::cerr << "[Master] rejected GPU client registration\n";
    }
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::ClientHeartbeat(grpc::ServerContext*,
    const gpu::lb::v1::ClientHeartbeatRequest* request, gpu::lb::v1::ClientHeartbeatResponse* response) {
    bool ok = clients_.heartbeat(request->client_id(), request->sequence_number(), request->status());
    response->set_accepted(ok);
    response->set_message(ok ? "heartbeat accepted" : "unknown client or stale sequence number");
    if (ok) {
        std::cout << "[Master] heartbeat received from GPU client "
                  << request->client_id() << " | sequence="
                  << request->sequence_number() << '\n';
    } else {
        std::cerr << "[Master] rejected heartbeat from GPU client "
                  << request->client_id() << " | sequence="
                  << request->sequence_number() << '\n';
    }
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::PullTask(grpc::ServerContext*,
    const gpu::lb::v1::PullTaskRequest* request, gpu::lb::v1::PullTaskResponse* response) {
    auto client = clients_.get(request->client_id());
    if (!client || client->info.status() != gpu::lb::v1::NODE_STATUS_AVAILABLE) {
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "client is not registered and available");
    }
    auto assignment = tasks_.pull(request->client_id());
    if (!assignment) {
        response->set_task_available(false);
        return grpc::Status::OK;
    }
    response->set_task_available(true);
    *response->mutable_task() = assignment->task;
    response->set_assignment_id(assignment->assignment_id);
    response->set_lease_expiry_ms(assignment->lease_expiry_ms);
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::AcknowledgeTask(grpc::ServerContext*,
    const gpu::lb::v1::AcknowledgeTaskRequest* request, gpu::lb::v1::AcknowledgeTaskResponse* response) {
    std::string message;
    bool ok = tasks_.acknowledge(request->client_id(), request->task_id(), request->accepted(),
                                 request->rejection_reason(), message);
    response->set_accepted(ok);
    response->set_message(message);
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::SubmitTaskResult(grpc::ServerContext*,
    const gpu::lb::v1::SubmitTaskResultRequest* request, gpu::lb::v1::SubmitTaskResultResponse* response) {
    std::string message;
    bool ok = tasks_.complete(request->client_id(), request->task_id(), request->status(), message);
    response->set_accepted(ok);
    response->set_message(message);
    return grpc::Status::OK;
}
