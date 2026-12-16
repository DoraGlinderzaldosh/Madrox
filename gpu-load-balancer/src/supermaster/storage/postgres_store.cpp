#include "supermaster/storage/postgres_store.hpp"
#include <iomanip>
#include <memory>
#include <sstream>
#include <stdexcept>

namespace {
struct PgResultDeleter {
    void operator()(PGresult* result) const {
        if (result) PQclear(result);
    }
};
using Result = std::unique_ptr<PGresult, PgResultDeleter>;

Result execute(PGconn* connection, const std::string& sql) {
    Result result(PQexec(connection, sql.c_str()));
    if (!result || (PQresultStatus(result.get()) != PGRES_COMMAND_OK &&
                    PQresultStatus(result.get()) != PGRES_TUPLES_OK)) {
        std::string error = PQerrorMessage(connection);
        throw std::runtime_error("PostgreSQL query failed: " + error);
    }
    return result;
}

Result executeParams(PGconn* connection, const std::string& sql,
                     const std::vector<std::string>& parameters) {
    std::vector<const char*> values;
    values.reserve(parameters.size());
    for (const auto& parameter : parameters) values.push_back(parameter.c_str());

    Result result(PQexecParams(connection, sql.c_str(),
        static_cast<int>(values.size()), nullptr, values.data(), nullptr, nullptr, 0));

    if (!result || (PQresultStatus(result.get()) != PGRES_COMMAND_OK &&
                    PQresultStatus(result.get()) != PGRES_TUPLES_OK)) {
        std::string error = PQerrorMessage(connection);
        throw std::runtime_error("PostgreSQL parameterized query failed: " + error);
    }
    return result;
}

std::string affectedRows(PGresult* result) {
    return PQcmdTuples(result);
}

bool changedOne(PGresult* result) {
    return affectedRows(result) == "1";
}

std::string value(PGresult* result, int row, int column) {
    if (PQgetisnull(result, row, column)) return {};
    return PQgetvalue(result, row, column);
}

std::string number(uint64_t value) {
    return std::to_string(value);
}

std::string toHex(const std::string& bytes) {
    std::ostringstream out;
    out << std::hex << std::setfill('0');
    for (unsigned char c : bytes) out << std::setw(2) << static_cast<unsigned>(c);
    return out.str();
}

uint64_t parseUnsigned(const std::string& text) {
    return text.empty() ? 0 : std::stoull(text);
}

class Transaction {
public:
    explicit Transaction(PGconn* connection) : connection_(connection) {
        execute(connection_, "BEGIN");
    }
    ~Transaction() {
        if (!finished_) {
            try { execute(connection_, "ROLLBACK"); } catch (...) {}
        }
    }
    void commit() {
        execute(connection_, "COMMIT");
        finished_ = true;
    }
private:
    PGconn* connection_;
    bool finished_ = false;
};
}

PostgresStore::PostgresStore(const std::string& connectionString) {
    connection_ = PQconnectdb(connectionString.c_str());
    if (!connection_ || PQstatus(connection_) != CONNECTION_OK) {
        std::string error = connection_ ? PQerrorMessage(connection_) : "connection allocation failed";
        if (connection_) {
            PQfinish(connection_);
            connection_ = nullptr;
        }
        throw std::runtime_error("could not open PostgreSQL connection: " + error);
    }
}

PostgresStore::~PostgresStore() {
    if (connection_) PQfinish(connection_);
}

void PostgresStore::initialize() {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    execute(connection_, R"SQL(
        CREATE TABLE IF NOT EXISTS masters (
            master_id TEXT PRIMARY KEY,
            endpoint TEXT NOT NULL,
            region TEXT NOT NULL DEFAULT '',
            lease_id TEXT NOT NULL,
            status INTEGER NOT NULL,
            total_slots BIGINT NOT NULL DEFAULT 0,
            available_slots BIGINT NOT NULL DEFAULT 0,
            total_gpu_memory_bytes BIGINT NOT NULL DEFAULT 0,
            available_gpu_memory_bytes BIGINT NOT NULL DEFAULT 0,
            average_gpu_utilization DOUBLE PRECISION NOT NULL DEFAULT 0,
            connected_clients BIGINT NOT NULL DEFAULT 0,
            heartbeat_sequence BIGINT NOT NULL DEFAULT 0,
            resource_sequence BIGINT NOT NULL DEFAULT 0,
            reserved_slots BIGINT NOT NULL DEFAULT 0,
            reserved_memory_bytes BIGINT NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS reserved_slots BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS reserved_memory_bytes BIGINT NOT NULL DEFAULT 0;
        CREATE TABLE IF NOT EXISTS subtasks (
            task_id TEXT PRIMARY KEY,
            parent_job_id TEXT NOT NULL DEFAULT '',
            priority INTEGER NOT NULL DEFAULT 0,
            status INTEGER NOT NULL,
            task_data BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS subtasks_pending_idx ON subtasks(status, priority DESC, created_at);
        CREATE TABLE IF NOT EXISTS assignments (
            assignment_id TEXT PRIMARY KEY,
            task_id TEXT NOT NULL UNIQUE REFERENCES subtasks(task_id),
            master_id TEXT NOT NULL REFERENCES masters(master_id),
            status TEXT NOT NULL,
            lease_expiry_ms BIGINT NOT NULL,
            reserved_slots INTEGER NOT NULL DEFAULT 1,
            reserved_memory_bytes BIGINT NOT NULL DEFAULT 0,
            assigned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMPTZ
        );
        CREATE TABLE IF NOT EXISTS task_results (
            task_id TEXT PRIMARY KEY REFERENCES subtasks(task_id),
            master_id TEXT NOT NULL,
            task_status INTEGER NOT NULL,
            result_uri TEXT NOT NULL DEFAULT '',
            result_sha256 TEXT NOT NULL DEFAULT '',
            execution_time_ms BIGINT NOT NULL DEFAULT 0,
            reported_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
    )SQL");

    auto expired = execute(connection_, R"SQL(
        SELECT task_id, master_id, reserved_memory_bytes FROM assignments
        WHERE lease_expiry_ms < (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
    )SQL");
    for (int i = 0; i < PQntuples(expired.get()); ++i) {
        const auto taskId = value(expired.get(), i, 0);
        const auto masterId = value(expired.get(), i, 1);
        const auto memory = value(expired.get(), i, 2);
        executeParams(connection_,
            "UPDATE subtasks SET status=1, updated_at=NOW() WHERE task_id=$1 AND status=2",
            {taskId});
        executeParams(connection_, R"SQL(
            UPDATE masters SET reserved_slots=GREATEST(reserved_slots-1,0),
                reserved_memory_bytes=GREATEST(reserved_memory_bytes-$2::BIGINT,0), updated_at=NOW()
            WHERE master_id=$1
        )SQL", {masterId, memory});
        executeParams(connection_, "DELETE FROM assignments WHERE task_id=$1", {taskId});
    }
    tx.commit();
}

bool PostgresStore::saveMaster(const gpu::lb::v1::MasterInfo& info, const std::string& lease) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        INSERT INTO masters(master_id, endpoint, region, lease_id, status, total_slots,
            available_slots, total_gpu_memory_bytes, available_gpu_memory_bytes,
            average_gpu_utilization, connected_clients, heartbeat_sequence, resource_sequence)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,0,0)
        ON CONFLICT(master_id) DO UPDATE SET endpoint=EXCLUDED.endpoint, region=EXCLUDED.region,
            lease_id=EXCLUDED.lease_id, status=EXCLUDED.status, total_slots=EXCLUDED.total_slots,
            available_slots=EXCLUDED.available_slots,
            total_gpu_memory_bytes=EXCLUDED.total_gpu_memory_bytes,
            available_gpu_memory_bytes=EXCLUDED.available_gpu_memory_bytes,
            average_gpu_utilization=EXCLUDED.average_gpu_utilization,
            connected_clients=EXCLUDED.connected_clients, heartbeat_sequence=0,
            resource_sequence=0, updated_at=NOW()
    )SQL", {info.master_id(), info.endpoint(), info.region(), lease,
        std::to_string(static_cast<int>(info.status())), number(info.total_slots()),
        number(info.available_slots()), number(info.total_gpu_memory_bytes()),
        number(info.available_gpu_memory_bytes()), std::to_string(info.average_gpu_utilization()),
        number(info.connected_clients())});
    tx.commit();
    return changedOne(result.get());
}

bool PostgresStore::updateMasterResources(const gpu::lb::v1::ResourceReportRequest& r) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        UPDATE masters SET total_slots=$3::BIGINT, available_slots=$4::BIGINT,
            total_gpu_memory_bytes=$5::BIGINT, available_gpu_memory_bytes=$6::BIGINT,
            average_gpu_utilization=$7::DOUBLE PRECISION, connected_clients=$8::BIGINT,
            status=$9::INTEGER, resource_sequence=$2::BIGINT, updated_at=NOW()
        WHERE master_id=$1 AND lease_id=$10 AND resource_sequence < $2::BIGINT
    )SQL", {r.master_id(), number(r.sequence_number()), number(r.total_slots()),
        number(r.available_slots()), number(r.total_gpu_memory_bytes()),
        number(r.available_gpu_memory_bytes()), std::to_string(r.average_gpu_utilization()),
        number(r.connected_clients()), std::to_string(static_cast<int>(
            r.connected_clients() ? gpu::lb::v1::NODE_STATUS_AVAILABLE :
                                    gpu::lb::v1::NODE_STATUS_UNAVAILABLE)), r.lease_id()});
    tx.commit();
    return changedOne(result.get());
}

bool PostgresStore::updateHeartbeat(const std::string& id, const std::string& lease, uint64_t sequence) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        UPDATE masters SET heartbeat_sequence=$3::BIGINT, status=$4::INTEGER, updated_at=NOW()
        WHERE master_id=$1 AND lease_id=$2 AND heartbeat_sequence < $3::BIGINT
    )SQL", {id, lease, number(sequence),
        std::to_string(static_cast<int>(gpu::lb::v1::NODE_STATUS_AVAILABLE))});
    tx.commit();
    return changedOne(result.get());
}

bool PostgresStore::markMasterUnavailable(const std::string& id) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_,
        "UPDATE masters SET status=$2::INTEGER, updated_at=NOW() WHERE master_id=$1",
        {id, std::to_string(static_cast<int>(gpu::lb::v1::NODE_STATUS_UNAVAILABLE))});
    tx.commit();
    return changedOne(result.get());
}

std::pair<uint32_t, uint64_t> PostgresStore::masterReservations(const std::string& id) {
    std::lock_guard lock(mutex_);
    auto rows = executeParams(connection_,
        "SELECT reserved_slots, reserved_memory_bytes FROM masters WHERE master_id=$1", {id});
    if (PQntuples(rows.get()) == 0) return {0, 0};
    return {static_cast<uint32_t>(parseUnsigned(value(rows.get(), 0, 0))),
            parseUnsigned(value(rows.get(), 0, 1))};
}

std::vector<gpu::lb::v1::Subtask> PostgresStore::loadPendingTasks() {
    std::lock_guard lock(mutex_);
    auto rows = execute(connection_,
        "SELECT encode(task_data, 'hex') FROM subtasks WHERE status=1 ORDER BY priority DESC, created_at");
    std::vector<gpu::lb::v1::Subtask> tasks;
    for (int i = 0; i < PQntuples(rows.get()); ++i) {
        std::string hex = value(rows.get(), i, 0);
        std::string bytes;
        bytes.reserve(hex.size() / 2);
        for (size_t j = 0; j + 1 < hex.size(); j += 2)
            bytes.push_back(static_cast<char>(std::stoi(hex.substr(j, 2), nullptr, 16)));
        gpu::lb::v1::Subtask task;
        if (!task.ParseFromString(bytes))
            throw std::runtime_error("invalid serialized subtask in database");
        tasks.push_back(std::move(task));
    }
    return tasks;
}

std::vector<std::string> PostgresStore::enqueueTasks(
    const google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask>& tasks) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    std::vector<std::string> rejected;
    for (const auto& task : tasks) {
        if (task.task_id().empty()) {
            rejected.push_back(task.task_id());
            continue;
        }
        std::string bytes;
        if (!task.SerializeToString(&bytes)) {
            rejected.push_back(task.task_id());
            continue;
        }
        auto result = executeParams(connection_, R"SQL(
            INSERT INTO subtasks(task_id,parent_job_id,priority,status,task_data)
            VALUES($1,$2,$3::INTEGER,1,decode($4,'hex'))
            ON CONFLICT(task_id) DO NOTHING RETURNING task_id
        )SQL", {task.task_id(), task.parent_job_id(), std::to_string(task.priority()), toHex(bytes)});
        if (PQntuples(result.get()) == 0) rejected.push_back(task.task_id());
    }
    tx.commit();
    return rejected;
}

bool PostgresStore::assignTask(const gpu::lb::v1::Subtask& task, const std::string& masterId,
                               const std::string& assignmentId, uint64_t leaseExpiryMs,
                               uint64_t memoryBytes) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto masterUpdate = executeParams(connection_, R"SQL(
        UPDATE masters SET reserved_slots=reserved_slots+1,
            reserved_memory_bytes=reserved_memory_bytes+$2::BIGINT, updated_at=NOW()
        WHERE master_id=$1 AND status=$3::INTEGER
            AND available_slots >= reserved_slots+1
            AND available_gpu_memory_bytes >= reserved_memory_bytes+$2::BIGINT
    )SQL", {masterId, number(memoryBytes),
        std::to_string(static_cast<int>(gpu::lb::v1::NODE_STATUS_AVAILABLE))});
    if (!changedOne(masterUpdate.get())) return false;

    auto taskUpdate = executeParams(connection_,
        "UPDATE subtasks SET status=2, updated_at=NOW() WHERE task_id=$1 AND status=1",
        {task.task_id()});
    if (!changedOne(taskUpdate.get())) return false;

    executeParams(connection_, R"SQL(
        INSERT INTO assignments(assignment_id,task_id,master_id,status,lease_expiry_ms,
                                reserved_slots,reserved_memory_bytes)
        VALUES($1,$2,$3,'ASSIGNED',$4::BIGINT,1,$5::BIGINT)
    )SQL", {assignmentId, task.task_id(), masterId, number(leaseExpiryMs), number(memoryBytes)});
    tx.commit();
    return true;
}

bool PostgresStore::requeueTask(const std::string& taskId, const std::string& masterId, uint64_t) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto assignment = executeParams(connection_,
        "DELETE FROM assignments WHERE task_id=$1 AND master_id=$2 RETURNING reserved_memory_bytes",
        {taskId, masterId});
    if (PQntuples(assignment.get()) == 0) return false;
    uint64_t memory = parseUnsigned(value(assignment.get(), 0, 0));
    executeParams(connection_, R"SQL(
        UPDATE masters SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$2::BIGINT,0), updated_at=NOW()
        WHERE master_id=$1
    )SQL", {masterId, number(memory)});
    executeParams(connection_,
        "UPDATE subtasks SET status=1, updated_at=NOW() WHERE task_id=$1", {taskId});
    tx.commit();
    return true;
}

std::optional<uint64_t> PostgresStore::completeTask(
    const gpu::lb::v1::ReportTaskCompletionRequest& r) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto assignment = executeParams(connection_, R"SQL(
        SELECT reserved_memory_bytes FROM assignments
        WHERE task_id=$1 AND master_id=$2 FOR UPDATE
    )SQL", {r.task_id(), r.master_id()});
    if (PQntuples(assignment.get()) == 0) return std::nullopt;
    uint64_t memory = parseUnsigned(value(assignment.get(), 0, 0));

    executeParams(connection_,
        "UPDATE subtasks SET status=$2::INTEGER, updated_at=NOW() WHERE task_id=$1",
        {r.task_id(), std::to_string(static_cast<int>(r.status()))});
    executeParams(connection_, R"SQL(
        INSERT INTO task_results(task_id,master_id,task_status,result_uri,result_sha256,execution_time_ms)
        VALUES($1,$2,$3::INTEGER,$4,$5,$6::BIGINT)
        ON CONFLICT(task_id) DO UPDATE SET master_id=EXCLUDED.master_id,
            task_status=EXCLUDED.task_status,result_uri=EXCLUDED.result_uri,
            result_sha256=EXCLUDED.result_sha256,execution_time_ms=EXCLUDED.execution_time_ms,
            reported_at=NOW()
    )SQL", {r.task_id(), r.master_id(), std::to_string(static_cast<int>(r.status())),
        r.result_uri(), r.result_sha256(), number(r.execution_time_ms())});
    executeParams(connection_,
        "UPDATE assignments SET status='COMPLETED', completed_at=NOW() WHERE task_id=$1",
        {r.task_id()});
    executeParams(connection_, R"SQL(
        UPDATE masters SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$2::BIGINT,0), updated_at=NOW()
        WHERE master_id=$1
    )SQL", {r.master_id(), number(memory)});
    tx.commit();
    return memory;
}
