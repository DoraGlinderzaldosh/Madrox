#pragma once
#include "client_manager.hpp"
#include "gpu_lb.pb.h"

class ResourceManager {
public:
    explicit ResourceManager(ClientManager& clients) : clients_(clients) {}
    gpu::lb::v1::MasterInfo snapshot(const std::string& id, const std::string& endpoint,
                                     const std::string& region) const;

private:
    ClientManager& clients_;
};
