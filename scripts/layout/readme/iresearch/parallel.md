# parallel

Tasks and the threads that run them: the scheduler and its queues, waiting for something without holding a thread (`interrupt`, `async_result`), and helpers that split work over threads (`parallel_for`, `shared_steps`).

How a query is cut into tasks is not here but in `server/execution/pipeline`, and the threads that wait for the network are in `server/network`.
