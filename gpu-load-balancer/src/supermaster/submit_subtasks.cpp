#include <grpcpp/grpcpp.h>
#include "gpu_lb.grpc.pb.h"
#include <cstdlib>
#include <chrono>
#include <iostream>
int main(int argc, char** argv) {
    if (argc < 3) {
        std::cerr << "Usage: submit_subtasks <supermaster_address> <task_id> [minimum_gpu_memory_mb]\n";
        return 1;
    }
    auto channel = grpc::CreateChannel(argv[1], grpc::InsecureChannelCredentials());
    auto stub = gpu::lb::v1::SupermasterService::NewStub(channel);
    gpu::lb::v1::SubmitSubtasksRequest request;
    auto* task = request.add_subtasks();
    task->set_task_id(argv[2]);
    if (argc > 3) task->mutable_requirements()->set_minimum_gpu_memory_bytes(
        std::stoull(argv[3]) * 1024ULL * 1024ULL);
    gpu::lb::v1::SubmitSubtasksResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    auto status = stub->SubmitSubtasks(&context, request, &response);
    if (!status.ok()) { std::cerr << status.error_message() << '\n'; return 1; }
    std::cout << response.message() << "; accepted=" << response.accepted_count() << '\n';
    return response.accepted_count() == 1 ? 0 : 1;
}
