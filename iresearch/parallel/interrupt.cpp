#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/execution/executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/time_point.hpp"
#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>
#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

void InterruptListeners::Interrupt() {
	absl::MutexLock guard(&lock);
	interrupted = true;
	for (auto *listener : listeners) {
		listener->Interrupted();
	}
}

void InterruptListeners::Clear() {
	absl::MutexLock guard(&lock);
	interrupted = false;
}

void InterruptListeners::Listen(InterruptListener &listener) {
	absl::MutexLock guard(&lock);
	listeners.push_back(&listener);
	if (interrupted) {
		listener.Interrupted();
	}
}

void InterruptListeners::Unlisten(InterruptListener &listener) {
	absl::MutexLock guard(&lock);
	const auto it = absl::c_find(listeners, &listener);
	*it = listeners.back();
	listeners.pop_back();
}

bool InterruptListeners::Sleep(absl::Duration duration) {
	absl::MutexLock guard(&lock);
	lock.AwaitWithTimeout(absl::Condition(&interrupted), duration);
	return !interrupted;
}

void InterruptListeners::SetDeadline(optional_idx ticks) {
	deadline.store(ticks, std::memory_order_relaxed);
}

std::chrono::steady_clock::time_point InterruptListeners::Deadline() const {
	const auto ticks = deadline.load(std::memory_order_relaxed);
	if (!ticks.IsValid()) {
		return std::chrono::steady_clock::time_point::max();
	}
	const auto left = TimePoint::ToNanos(static_cast<int64_t>(ticks.GetIndex()) - TimePoint::Now());
	return std::chrono::steady_clock::now() + std::chrono::nanoseconds(left);
}

const char *InterruptListeners::StopReason() {
	{
		absl::MutexLock guard(&lock);
		if (interrupted) {
			return InterruptException::INTERRUPT_MESSAGE;
		}
	}
	const auto ticks = deadline.load(std::memory_order_relaxed);
	const bool passed = ticks.IsValid() && static_cast<idx_t>(TimePoint::Now()) >= ticks.GetIndex();
	return passed ? InterruptException::TIMEOUT_MESSAGE : nullptr;
}

InterruptState::InterruptState() : mode(InterruptMode::NO_INTERRUPTS) {
}
InterruptState::InterruptState(std::weak_ptr<Task> task) : mode(InterruptMode::TASK), current_task(std::move(task)) {
}
InterruptState::InterruptState(std::weak_ptr<InterruptDoneSignalState> signal_state_p)
    : mode(InterruptMode::BLOCKING), signal_state(std::move(signal_state_p)) {
}

void InterruptState::Callback() const {
	if (mode == InterruptMode::TASK) {
		auto task = current_task.lock();

		if (!task) {
			return;
		}

		task->Reschedule();
	} else if (mode == InterruptMode::BLOCKING) {
		auto signal_state_l = signal_state.lock();

		if (!signal_state_l) {
			return;
		}

		// Signal the caller, who is currently blocked
		signal_state_l->Signal();
	} else {
		throw InternalException("Callback made on InterruptState without valid interrupt mode specified");
	}
}

void InterruptDoneSignalState::Signal() {
	lock.Lock();
	done = true;
	lock.Unlock();
}

void InterruptDoneSignalState::Await() {
	TaskScheduler::BlockingScope blocking;
	lock.LockWhen(absl::Condition(&done));
	done = false;
	lock.Unlock();
}

} // namespace duckdb
