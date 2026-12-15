#include "master/client_manager.hpp"

bool ClientManager::registerClient(const gpu::lb::v1::ClientInfo& info) {
    if (info.client_id().empty() || info.gpus().empty()) return false;
    std::lock_guard lock(mutex_);
    auto now = std::chrono::steady_clock::now();
    auto it = clients_.find(info.client_id());
    if (it == clients_.end()) {
        clients_.emplace(info.client_id(), Entry{info, now, 0});
    } else {
        it->second.info = info;
        it->second.last_seen = now;
    }
    return true;
}

bool ClientManager::heartbeat(const std::string& id, uint64_t sequence,
                              gpu::lb::v1::NodeStatus status) {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(id);
    if (it == clients_.end() || sequence <= it->second.last_sequence) return false;
    it->second.last_sequence = sequence;
    it->second.last_seen = std::chrono::steady_clock::now();
    it->second.info.set_status(status);
    return true;
}

std::optional<ClientManager::Entry> ClientManager::get(const std::string& id) const {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(id);
    if (it == clients_.end()) return std::nullopt;
    return it->second;
}

std::vector<ClientManager::Entry> ClientManager::snapshot() const {
    std::lock_guard lock(mutex_);
    std::vector<Entry> result;
    result.reserve(clients_.size());
    for (const auto& [id, entry] : clients_) result.push_back(entry);
    return result;
}

void ClientManager::expireClients(std::chrono::seconds timeout) {
    std::lock_guard lock(mutex_);
    const auto now = std::chrono::steady_clock::now();
    for (auto& [id, entry] : clients_) {
        if (now - entry.last_seen > timeout)
            entry.info.set_status(gpu::lb::v1::NODE_STATUS_UNAVAILABLE);
    }
}
