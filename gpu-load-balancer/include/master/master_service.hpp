#pragma once
#include "client_manager.hpp"
#include "task_queue.hpp"
#include "gpu_lb.grpc.pb.h"

class MasterServiceImpl final : public gpu::lb::v1::MasterService::Service {
public:
    MasterServiceImpl(ClientManager& clients, TaskQueue& tasks)
        : clients_(clients), tasks_(tasks) {}

    grpc::Status AssignTasks(grpc::ServerContext*, const gpu::lb::v1::AssignTasksRequest*,
                             gpu::lb::v1::AssignTasksResponse*) override;
    grpc::Status RegisterClient(grpc::ServerContext*, const gpu::lb::v1::RegisterClientRequest*,
                                gpu::lb::v1::RegisterClientResponse*) override;
    grpc::Status ClientHeartbeat(grpc::ServerContext*, const gpu::lb::v1::ClientHeartbeatRequest*,
                                 gpu::lb::v1::ClientHeartbeatResponse*) override;
    grpc::Status PullTask(grpc::ServerContext*, const gpu::lb::v1::PullTaskRequest*,
                          gpu::lb::v1::PullTaskResponse*) override;
    grpc::Status AcknowledgeTask(grpc::ServerContext*, const gpu::lb::v1::AcknowledgeTaskRequest*,
                                 gpu::lb::v1::AcknowledgeTaskResponse*) override;
    grpc::Status SubmitTaskResult(grpc::ServerContext*, const gpu::lb::v1::SubmitTaskResultRequest*,
                                  gpu::lb::v1::SubmitTaskResultResponse*) override;

private:
    ClientManager& clients_;
    TaskQueue& tasks_;
};
