#pragma once
#include "supermaster/master_registry.hpp"
#include <optional>
class MasterSelector {
public:
    explicit MasterSelector(MasterRegistry& registry) : registry_(registry) {}
    std::optional<MasterRecord> select(const gpu::lb::v1::Subtask& task) const;
private:
    MasterRegistry& registry_;
};
