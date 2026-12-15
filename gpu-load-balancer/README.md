# Supermaster implementation

This adds a real Supermaster alongside the existing Master implementation.

## Build

```bash
make clean
make
```

## Run

Start the Supermaster:
```bash
make run-supermaster
```

Start each Master in separate terminals:
```bash
make run-master-1
make run-master-2
```

Start simulated clients:
```bash
./build/simulated_client 127.0.0.1:7101 gpu-client-1 ap-south
./build/simulated_client 127.0.0.1:7102 gpu-client-2 ap-south
```

Submit a sample subtask:
```bash
./build/submit_subtasks 127.0.0.1:7000 demo-task 1024
```
The final argument is the minimum GPU memory in MiB.

## Scheduling behavior

- Masters register with a generated lease.
- Heartbeats are checked every 10 seconds; stale Masters become unavailable.
- Resource reports are validated by lease and monotonically increasing sequence.
- Subtasks are queued and dispatched to an eligible Master.
- Eligibility checks Master availability, available slots (including outstanding reservations), and aggregate free GPU memory.
- Eligible Masters are ranked using average GPU utilization and available slots.
- Failed assignments are requeued.

## Important MVP limitations

- `SubmitSubtasks` is a small protocol extension to the supplied `gpu_lb.proto`; rebuild regenerates protobuf/gRPC sources.
- Resource reports are aggregate values. This selector cannot verify individual GPU backend or compute capability because `MasterInfo` does not contain those fields.
- The selector treats each subtask as one slot and uses its minimum GPU memory requirement. It does not yet perform per-GPU placement.
- This version does not yet implement reservation release/reconciliation when tasks complete. Do not treat long-running repeated dispatch as production-safe; the next improvement should track task-to-Master reservations and release them on completion/lease expiry.
- Insecure gRPC credentials are appropriate only for local development.
- The sample subtask CLI sends one task with no real payload; it validates the scheduling path, not GPU execution.
