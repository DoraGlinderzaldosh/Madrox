#pragma once
#include "supermaster/master_registry.hpp"
class ResourceTracker {
public:
    explicit ResourceTracker(MasterRegistry& registry) : registry_(registry) {}
    bool update(const gpu::lb::v1::ResourceReportRequest& r, const std::string& lease) {
        return registry_.updateResources(r, lease);
    }
private:
    MasterRegistry& registry_;
};
