#include <grpcpp/grpcpp.h>
#include "gpu_lb.grpc.pb.h"
#include <chrono>
#include <iostream>
#include <mutex>
#include <string>
#include <unordered_map>

class MockSupermaster final : public gpu::lb::v1::SupermasterService::Service {
public:
    grpc::Status RegisterMaster(grpc::ServerContext*, const gpu::lb::v1::RegisterMasterRequest* request,
                                gpu::lb::v1::RegisterMasterResponse* response) override {
        if (!request->has_master() || request->master().master_id().empty())
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "master information required");
        std::lock_guard lock(mutex_);
        const auto& info = request->master();
        masters_[info.master_id()] = info;
        response->set_accepted(true);
        response->set_master_id(info.master_id());
        response->set_lease_id("lease-" + info.master_id());
        response->set_heartbeat_interval_ms(3000);
        response->set_message("registered");
        std::cout << "[Supermaster] registered " << info.master_id() << " at "
                  << info.endpoint() << '\n';
        return grpc::Status::OK;
    }

    grpc::Status MasterHeartbeat(grpc::ServerContext*, const gpu::lb::v1::MasterHeartbeatRequest* request,
                                 gpu::lb::v1::MasterHeartbeatResponse* response) override {
        std::lock_guard lock(mutex_);
        auto it = masters_.find(request->master_id());
        bool valid = it != masters_.end() && request->lease_id() == "lease-" + request->master_id();
        response->set_accepted(valid);
        response->set_next_heartbeat_ms(3000);
        response->set_message(valid ? "ok" : "unknown master or invalid lease");
        return grpc::Status::OK;
    }

    grpc::Status ReportResources(grpc::ServerContext*, const gpu::lb::v1::ResourceReportRequest* request,
                                 gpu::lb::v1::ResourceReportResponse* response) override {
        std::lock_guard lock(mutex_);
        auto it = masters_.find(request->master_id());
        bool valid = it != masters_.end() && request->lease_id() == "lease-" + request->master_id();
        if (valid) {
            it->second.set_total_slots(request->total_slots());
            it->second.set_available_slots(request->available_slots());
            it->second.set_total_gpu_memory_bytes(request->total_gpu_memory_bytes());
            it->second.set_available_gpu_memory_bytes(request->available_gpu_memory_bytes());
            it->second.set_average_gpu_utilization(request->average_gpu_utilization());
            it->second.set_connected_clients(request->connected_clients());
            std::cout << "[Supermaster] " << request->master_id()
                      << " clients=" << request->connected_clients()
                      << " GPUs=" << request->total_slots()
                      << " free_mem=" << request->available_gpu_memory_bytes() << " bytes\n";
        }
        response->set_accepted(valid);
        response->set_message(valid ? "resource report accepted" : "unknown master or invalid lease");
        return grpc::Status::OK;
    }

    grpc::Status ReportTaskCompletion(grpc::ServerContext*, const gpu::lb::v1::ReportTaskCompletionRequest*,
                                      gpu::lb::v1::ReportTaskCompletionResponse* response) override {
        response->set_accepted(true);
        response->set_message("completion recorded by mock");
        return grpc::Status::OK;
    }

private:
    std::mutex mutex_;
    std::unordered_map<std::string, gpu::lb::v1::MasterInfo> masters_;
};

int main(int argc, char** argv) {
    const std::string address = argc > 1 ? argv[1] : "127.0.0.1:7000";
    MockSupermaster service;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    auto server = builder.BuildAndStart();
    if (!server) {
        std::cerr << "Failed to start mock Supermaster\n";
        return 1;
    }
    std::cout << "Mock Supermaster listening on " << address << '\n';
    server->Wait();
}
