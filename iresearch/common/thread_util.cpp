#include "iresearch/common/thread.hpp"
#include <chrono>
#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/time_point.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

void ThreadUtil::SleepMs(idx_t sleep_ms, optional_ptr<ClientContext> context) {
	auto start_time = TimePoint::Tick();
	static constexpr idx_t DEFAULT_SLEEP_INTERVAL_MS = 100;

	TaskScheduler::BlockingScope blocking;
	while (true) {
		if (context) {
			context->InterruptCheck();
		}
		auto elapsed_ms = static_cast<idx_t>(start_time.ElapsedMillis());
		if (elapsed_ms >= sleep_ms) {
			break;
		}
		auto remaining_ms = sleep_ms - elapsed_ms;
		std::this_thread::sleep_for(std::chrono::milliseconds(std::min(remaining_ms, DEFAULT_SLEEP_INTERVAL_MS)));
	}
}

std::thread::id ThreadUtil::GetThreadId() {
	return std::this_thread::get_id();
}

} // namespace duckdb
