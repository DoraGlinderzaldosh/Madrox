#pragma once
#include "supermaster/master_registry.hpp"
#include <chrono>
class MasterHealthTracker {
public:
    explicit MasterHealthTracker(MasterRegistry& registry) : registry_(registry) {}
    void expire(std::chrono::seconds timeout);
private:
    MasterRegistry& registry_;
};
