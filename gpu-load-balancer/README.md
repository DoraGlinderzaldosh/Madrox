# GPU Load Balancer

A hierarchical, resource-aware load balancer designed to distribute computational workloads across geographically distributed GPU resources.

## Project Overview

The system follows a hierarchical architecture consisting of:

- **Supermaster:** Coordinates multiple Masters and distributes subtasks based on resource availability.
- **Master:** Manages connected GPU clients, tracks resources, and distributes tasks locally.
- **GPU Clients:** Register their GPU capabilities, request tasks, execute workloads, and submit results.

Task decomposition happens separately. The Supermaster receives already-divided subtasks and decides which Master should execute them.

## Architecture

```mermaid
flowchart TB
    SM["Supermaster"]

    M1["Master 1<br/>master_main.cpp"]
    M2["Master 2<br/>master_main.cpp"]

    SM <-->|"Registration · Heartbeats · Resource Reports"| M1
    SM <-->|"Registration · Heartbeats · Resource Reports"| M2

    subgraph Master1["Master 1 Components"]
        MS1["MasterService"]
        CM1["ClientManager"]
        TQ1["TaskQueue"]
        RM1["ResourceManager"]
        SR1["SupermasterReporter"]

        MS1 --- CM1
        MS1 --- TQ1
        MS1 --- RM1
        SR1 --- RM1
    end

    subgraph Master2["Master 2 Components"]
        MS2["MasterService"]
        CM2["ClientManager"]
        TQ2["TaskQueue"]
        RM2["ResourceManager"]
        SR2["SupermasterReporter"]

        MS2 --- CM2
        MS2 --- TQ2
        MS2 --- RM2
        SR2 --- RM2
    end

    M1 --- Master1
    M2 --- Master2

    C1["GPU Client 1<br/>simulated_client.cpp"]
    C2["GPU Client 2<br/>simulated_client.cpp"]

    M1 <-->|"Registration · Heartbeats · Task Requests · Results"| C1
    M2 <-->|"Registration · Heartbeats · Task Requests · Results"| C2
```

---

## Protocol and Data Models

### Overview

The communication protocol establishes a common interface between the Supermaster, Masters, and GPU clients using **Protocol Buffers and gRPC**.

The source of truth for the communication protocol is:

`common/proto/gpu_lb.proto`

Package:

```protobuf
package gpu.lb.v1;
```

C++ arenas are enabled to support more efficient memory allocation:

```protobuf
option cc_enable_arenas = true;
```

### Enumerations

| Enum | Purpose |
|---|---|
| `NodeStatus` | Tracks node availability and health |
| `TaskStatus` | Tracks the task lifecycle |
| `AssignmentStatus` | Represents task assignment acknowledgement |
| `ComputeBackend` | Identifies GPU execution backends such as CUDA, HIP, OpenCL, and WebGPU |

**NodeStatus:**

```text
UNSPECIFIED
AVAILABLE
BUSY
UNAVAILABLE
FAILED
```

**TaskStatus:**

```text
UNSPECIFIED
PENDING
ASSIGNED
RUNNING
COMPLETED
FAILED
```

**AssignmentStatus:**

```text
UNSPECIFIED
ACCEPTED
REJECTED
PARTIAL
```

**ComputeBackend:**

```text
UNSPECIFIED
CUDA
HIP
OPENCL
WEBGPU
```

### Core Data Models

| Message | Responsibility |
|---|---|
| `GPUDevice` | Describes GPU hardware, memory, utilization, and compute capabilities |
| `ClientInfo` | Stores GPU client identity, region, devices, CPU, RAM, and status |
| `MasterInfo` | Stores Master endpoint, region, capacity, GPU resources, and health |
| `TaskRequirements` | Defines the resource requirements of a subtask |
| `Subtask` | Represents an individual unit of work |

### gRPC Services

Two primary services are defined.

**SupermasterService**

| RPC | Responsibility |
|---|---|
| `RegisterMaster` | Register a new Master |
| `MasterHeartbeat` | Receive Master health updates |
| `ReportResources` | Receive Master resource information |
| `ReportTaskCompletion` | Receive task completion information |

**MasterService**

| RPC | Responsibility |
|---|---|
| `AssignTasks` | Receive subtasks from the Supermaster |
| `RegisterClient` | Register GPU clients |
| `ClientHeartbeat` | Track GPU client health |
| `PullTask` | Allow clients to request work |
| `AcknowledgeTask` | Process task acceptance or rejection |
| `SubmitTaskResult` | Receive execution results |

### Protocol Code Generation

CMake generates the C++ protobuf and gRPC source files:

```text
build/
└── generated/
    ├── gpu_lb.pb.cc
    ├── gpu_lb.pb.h
    ├── gpu_lb.grpc.pb.cc
    └── gpu_lb.grpc.pb.h
```

The generated files are compiled into:

```text
build/libgpu_protocol.a
```

---

## Master Implementation

### Overview

The Master node manages GPU clients, tracks available computing resources, maintains a local task queue, and communicates with the Supermaster.

A Mock Supermaster and simulated GPU clients are included for local integration testing.

### Component Responsibilities

| Component | Responsibility |
|---|---|
| Mock Supermaster | Accepts Master registrations, heartbeats, and resource reports |
| Master 1 / Master 2 | Manage GPU clients and distribute tasks locally |
| MasterService | Exposes the gRPC API used by GPU clients |
| ClientManager | Tracks registered clients, heartbeats, and availability |
| TaskQueue | Maintains pending tasks and manages their lifecycle |
| ResourceManager | Aggregates GPU memory, slots, utilization, and client information |
| SupermasterReporter | Registers the Master and periodically reports its status and resources |
| GPU Clients | Register, report resources, request tasks, execute them, and submit results |

### Project Structure

```text
gpu-load-balancer/
├── common/
│   └── proto/
│       └── gpu_lb.proto
│
├── include/
│   └── master/
│       ├── client_manager.hpp
│       ├── task_queue.hpp
│       ├── resource_manager.hpp
│       ├── master_service.hpp
│       └── supermaster_reporter.hpp
│
├── src/
│   ├── client_manager.cpp
│   ├── task_queue.cpp
│   ├── resource_manager.cpp
│   ├── master_service.cpp
│   ├── supermaster_reporter.cpp
│   ├── master_main.cpp
│   ├── mock_supermaster.cpp
│   └── simulated_client.cpp
│
├── tests/
│
├── CMakeLists.txt
├── Makefile
└── README.md
```

### Header Files

| File | Purpose |
|---|---|
| `client_manager.hpp` | Defines the GPU client registry and availability tracking interface |
| `task_queue.hpp` | Defines local task storage and task lifecycle management |
| `resource_manager.hpp` | Defines resource aggregation and reporting |
| `master_service.hpp` | Declares the gRPC service implemented by each Master |
| `supermaster_reporter.hpp` | Defines communication between a Master and the Supermaster |

### Source Files

| File | Purpose |
|---|---|
| `client_manager.cpp` | Implements client registration, heartbeat updates, and expiration |
| `task_queue.cpp` | Implements task enqueueing, assignment, acknowledgement, and completion |
| `resource_manager.cpp` | Calculates aggregate GPU resources and availability |
| `master_service.cpp` | Implements the Master gRPC API |
| `supermaster_reporter.cpp` | Implements Master registration, heartbeats, and resource reporting |
| `master_main.cpp` | Initializes and starts a Master node |
| `mock_supermaster.cpp` | Runs a temporary Supermaster for local testing |
| `simulated_client.cpp` | Simulates GPU clients without requiring physical GPUs |

### How It Works

#### 1. Master Registration

When a Master starts:

1. It initializes its internal managers.
2. It starts its gRPC server.
3. It connects to the Supermaster.
4. It registers itself and receives a lease ID.
5. It begins sending periodic heartbeats and resource reports.

#### 2. GPU Client Registration

A GPU client connects to a Master and registers its information, including:

- Client ID and hostname.
- Region.
- GPU vendor and model.
- Total and available GPU memory.
- Compute capability.
- Compute backend.
- GPU utilization.

The Master stores this information in its `ClientManager`.

#### 3. Heartbeat and Availability Tracking

GPU clients periodically send heartbeats.

The Master updates their last-seen timestamps and tracks their availability.

Clients that stop sending heartbeats beyond the configured timeout are marked unavailable.

#### 4. Resource Aggregation

The `ResourceManager` aggregates information from registered GPU clients.

It calculates:

- Total GPU slots.
- Available GPU slots.
- Total GPU memory.
- Available GPU memory.
- Average GPU utilization.
- Connected client count.

The Master periodically sends these resource reports to the Supermaster.

#### 5. Local Task Management

The Master maintains a local task queue.

Tasks move through the following lifecycle:

```text
PENDING
   |
   v
ASSIGNED
   |
   v
RUNNING
   |
   v
COMPLETED / FAILED
```

GPU clients request work using `PullTask`.

The Master assigns pending tasks, processes acknowledgements, and receives execution results.

---

## Build Instructions

Configure the project:

```bash
make configure
```

Build:

```bash
make
```

Clean build artifacts:

```bash
make clean
```

Rebuild:

```bash
make rebuild
```

## Running the Local Setup

Run each component in a separate terminal from the repository root.

**Terminal 1 — Mock Supermaster**

```bash
make run-supermaster
```

Listens on:

```text
127.0.0.1:7000
```

**Terminal 2 — Master 1**

```bash
make run-master-1
```

Listens on:

```text
127.0.0.1:7101
```

**Terminal 3 — Master 2**

```bash
make run-master-2
```

Listens on:

```text
127.0.0.1:7102
```

**Terminal 4 — GPU Client 1**

```bash
./build/simulated_client 127.0.0.1:7101 gpu-client-1 ap-south
```

**Terminal 5 — GPU Client 2**

```bash
./build/simulated_client 127.0.0.1:7102 gpu-client-2 ap-south
```

---

## Development Roadmap

| Milestone | Description | Status |
|---|---|---|
| Protocol and data models | Define protobuf messages, enums, and gRPC services | Completed |
| Master implementation | Client management, heartbeats, resource reporting, and local task queue | Completed |
| Supermaster implementation | Master registration, health tracking, and dynamic Master selection | Upcoming |
| Resource-aware scheduling | Match subtasks with available GPU resources | Planned |
| GPU client integration | Integrate real GPU execution | Planned |
| Failure handling and HAProxy | Handle node failures, reassignment, and connection-level load balancing | Planned |
| Integration and benchmarks | End-to-end testing, scalability, and performance evaluation | Planned |

## Upcoming: Supermaster

The next milestone is implementing the actual Supermaster.

Its responsibilities will include:

- Registering and tracking multiple Masters.
- Maintaining Master health and resource information.
- Dynamically selecting suitable Masters for incoming subtasks.
- Distributing subtasks across available Masters.
- Tracking task assignments and acknowledgements.

The Mock Supermaster used for local testing will be replaced by the actual implementation.

---

**Current implementation:** The communication protocol and Master infrastructure are in place. Multiple Masters can be started locally, register with the Mock Supermaster, and manage simulated GPU clients.

The next step is building the central coordination layer that enables intelligent, resource-aware distribution across multiple Masters.