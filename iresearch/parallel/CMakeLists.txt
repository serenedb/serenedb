target_sources(iresearch PRIVATE parallel_for.cpp interrupt_listeners.cpp)

sdb_unity_sources(
    iresearch
    parallel
    interrupt.cpp
    sharded_counter.cpp
    task_executor.cpp
    task_scheduler.cpp
    task_scheduler_pool.cpp
    task_scheduler_queue.cpp
)
