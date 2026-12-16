#include "iresearch/parallel/task_scheduler_pool.hpp"

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/thread.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "lightweightsemaphore.h"

#ifndef DUCKDB_NO_THREADS
#include <functional>
#include <stdexcept>
#include <type_traits>
#endif

#if defined(_WIN32)
#include <windows.h>
#elif defined(__GNUC__)
#include <sched.h>
#include <unistd.h>
#if defined(__GLIBC__)
#include <pthread.h>
#endif
#endif

namespace duckdb {

#ifndef DUCKDB_NO_THREADS
// Threshold for AUTO thread pinning.
static constexpr idx_t THREAD_PIN_THRESHOLD = 64;
#endif

#ifdef DUCKDB_NO_THREADS

struct TaskSchedulerThread {};

#elif defined(__APPLE__)

// macOS pthreads default to a 512KB stack and ignore RLIMIT_STACK, whereas glibc
// sizes them from it (~8MB). duckdb's recursive optimizer overflows 512KB, and
// std::thread has no stack-size knob, so run workers on pthreads with an 8MB stack.
struct TaskSchedulerThread {
	explicit TaskSchedulerThread(std::function<void()> entry) {
		// Box the entry on the heap so it can pass through pthread's void* arg;
		// the running thread adopts and frees it in Trampoline.
		auto boxed_entry = std::make_unique<std::function<void()>>(std::move(entry));
		pthread_attr_t attr;
		pthread_attr_init(&attr);
		pthread_attr_setstacksize(&attr, 8 * 1024 * 1024);
		const int rc = pthread_create(&handle, &attr, &Trampoline, boxed_entry.get());
		pthread_attr_destroy(&attr);
		if (rc != 0) {
			throw std::runtime_error("could not create task scheduler thread");
		}
		boxed_entry.release(); // ownership passes to the running thread
	}
	void Join() {
		pthread_join(handle, nullptr);
	}
	bool IsCurrentThread() const {
		return pthread_equal(handle, pthread_self()) != 0;
	}
	void SetAffinity(const std::vector<int> &, idx_t) {
	}
	void SetAffinityAll(const std::vector<int> &) {
	}

	static void *Trampoline(void *arg) {
		std::unique_ptr<std::function<void()>> fn(static_cast<std::function<void()> *>(arg));
		(*fn)();
		return nullptr;
	}
	pthread_t handle;
};

#else

struct TaskSchedulerThread {
	explicit TaskSchedulerThread(std::function<void()> entry) : internal_thread(std::move(entry)) {
	}
	void Join() {
		internal_thread.join();
	}
	bool IsCurrentThread() const {
		return internal_thread.get_id() == std::this_thread::get_id();
	}
	void SetAffinity(const std::vector<int> &available_cpus, idx_t thread_idx) {
#if defined(__GLIBC__)
		if (thread_idx < available_cpus.size()) {
			const auto cpu_id = available_cpus[thread_idx];
			cpu_set_t cpuset;
			CPU_ZERO(&cpuset);
			CPU_SET(cpu_id, &cpuset);
			// if we did not manage to set affinity, the thread just does not have affinity, which is OK
			pthread_setaffinity_np(internal_thread.native_handle(), sizeof(cpu_set_t), &cpuset);
		}
#endif
	}
	void SetAffinityAll(const std::vector<int> &available_cpus) {
#if defined(__GLIBC__)
		if (available_cpus.empty()) {
			return;
		}
		cpu_set_t cpuset;
		CPU_ZERO(&cpuset);
		for (const auto cpu_id : available_cpus) {
			CPU_SET(cpu_id, &cpuset);
		}
		pthread_setaffinity_np(internal_thread.native_handle(), sizeof(cpu_set_t), &cpuset);
#endif
	}

	std::thread internal_thread;
};

#endif

struct TaskSchedulerSpare {
	std::unique_ptr<TaskSchedulerThread> thread;
	std::atomic<bool> marker {true};
	std::atomic<bool> done {false};
	duckdb_moodycamel::LightweightSemaphore wake;
};

TaskSchedulerPool::TaskSchedulerPool(DatabaseInstance &db_p)
    : db(db_p), requested_thread_count(0), current_thread_count(1) {
}

TaskSchedulerPool::~TaskSchedulerPool() {
}

void TaskSchedulerPool::SetThreads(idx_t n) {
	requested_thread_count = n;
}

idx_t TaskSchedulerPool::NumberOfThreads() {
	return current_thread_count.load();
}

#ifndef DUCKDB_NO_THREADS
static std::vector<int> GetProcessCPUMask() {
#if defined(__GLIBC__)
	cpu_set_t cpuset;
	CPU_ZERO(&cpuset);
	if (sched_getaffinity(getpid(), sizeof(cpu_set_t), &cpuset) != 0) {
		return {};
	}
	std::vector<int> available_cpus;
	for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
		if (CPU_ISSET(cpu, &cpuset)) {
			available_cpus.push_back(cpu);
		}
	}
	return available_cpus;
#else
	return {};
#endif
}

// Returns the available CPU ids when the pool should pin its threads, or an empty vector to skip pinning.
// Thread count means the number of threads that the pool should contain.
static std::vector<int> GetAvailableCPUsForPinning(ThreadPinMode pin_thread_mode, idx_t thread_count,
                                              idx_t external_threads) {
	if (pin_thread_mode == ThreadPinMode::OFF) {
		return {};
	}

	// Only pin when there're enough cores available.
	auto available_cpus = GetProcessCPUMask();
	if (available_cpus.size() < thread_count) {
		return {};
	}

	// If mode is ON, we need to pin the threads.
	if (pin_thread_mode == ThreadPinMode::ON) {
		return available_cpus;
	}

	// Under AUTO mode, only pin when thread count from user setting exceeds the threshold.
	if (thread_count + external_threads >= THREAD_PIN_THRESHOLD) {
		return available_cpus;
	}

	return {};
}
#endif

#ifndef DUCKDB_NO_THREADS
static void ThreadExecuteTasks(TaskScheduler *scheduler, std::atomic<bool> *marker) {
	scheduler->ExecuteForever(marker);
}
#endif

void TaskSchedulerPool::ReapSpares() {
#ifndef DUCKDB_NO_THREADS
	std::erase_if(spares, [](const std::unique_ptr<TaskSchedulerSpare> &spare) {
		if (!spare->done.load()) {
			return false;
		}
		spare->thread->Join();
		return true;
	});
#endif
}

bool TaskSchedulerPool::Rest(TaskScheduler &scheduler, TaskSchedulerSpare &spare) {
	{
		absl::MutexLock guard(spare_lock);
		if (spares_stopped || !spare.marker.load()) {
			return false;
		}
		resting.push_back(&spare);
	}
	if (!spare.wake.wait(TaskScheduler::INITIAL_FLUSH_WAIT)) {
		scheduler.FlushThread();
		spare.wake.wait();
	}
	return spare.marker.load();
}

void TaskSchedulerPool::StopSpares(TaskScheduler &scheduler) {
#ifndef DUCKDB_NO_THREADS
	std::vector<std::unique_ptr<TaskSchedulerSpare>> stopped;
	{
		absl::MutexLock guard(spare_lock);
		spares_stopped = true;
		for (auto &spare : spares) {
			spare->marker = false;
		}
		for (auto *spare : resting) {
			spare->wake.signal();
		}
		resting.clear();
		stopped = std::move(spares);
		spares.clear();
	}
	scheduler.WakeAll();
	for (auto &spare : stopped) {
		spare->thread->Join();
	}
#endif
}

bool TaskSchedulerPool::SpawnSpare(TaskScheduler &scheduler) {
#ifndef DUCKDB_NO_THREADS
	absl::MutexLock guard(spare_lock);
	if (spares_stopped) {
		return false;
	}
	if (!resting.empty()) {
		resting.back()->wake.signal();
		resting.pop_back();
		return true;
	}
	ReapSpares();
	auto spare = std::make_unique<TaskSchedulerSpare>();
	try {
		spare->thread = std::make_unique<TaskSchedulerThread>([&scheduler, this, spare_ptr = spare.get()] {
			do {
				scheduler.ExecuteSpare(&spare_ptr->marker);
			} while (Rest(scheduler, *spare_ptr));
			scheduler.FlushThread();
			spare_ptr->done = true;
		});
	} catch (std::exception &ex) {
		return false;
	}
	spare->thread->SetAffinityAll(GetProcessCPUMask());
	spares.push_back(std::move(spare));
	return true;
#else
	return false;
#endif
}

void TaskSchedulerPool::RelaunchThreads(TaskScheduler &scheduler, bool destroy) {
#ifndef DUCKDB_NO_THREADS
	auto &config = DBConfig::GetConfig(db);
	auto new_thread_count = destroy ? 0 : requested_thread_count.load();

	idx_t external_threads = 0;
	ThreadPinMode pin_thread_mode = ThreadPinMode::AUTO;
	if (!destroy) {
		// If we are destroying, i.e., calling ~TaskScheduler, we don't want to read the settings
		external_threads = Settings::Get<ExternalThreadsSetting>(config);
		pin_thread_mode = Settings::Get<PinThreadsSetting>(db);
	}

	if (destroy) {
		StopSpares(scheduler);
	} else if (spares_stopped.load(std::memory_order_relaxed)) {
		absl::MutexLock guard(spare_lock);
		spares_stopped = false;
	}

	if (threads.size() == new_thread_count) {
		current_thread_count = threads.size() + external_threads;
		scheduler.SetTargetThreads(threads.size());
		return;
	}

	// Resolve thread pinning once: it applies both to the kept caller (re-pinned to its new index below) and to the
	// threads spawned afterwards.
	const auto available_cpus = GetAvailableCPUsForPinning(pin_thread_mode, new_thread_count, external_threads);
	const auto process_cpus = available_cpus.empty() ? GetProcessCPUMask() : std::vector<int>();

	// Stop every worker except the calling thread, detecting it in the same pass. A SET threads runs on the session's
	// own pool worker, which cannot join itself, so it is kept alive and reconciled by the spawn step below. We stop
	// even when increasing so the survivors follow the current affinity mask.
	idx_t self = threads.size();
	idx_t stopped = 0;
	for (idx_t i = 0; i < threads.size(); i++) {
		if (self == threads.size() && threads[i]->IsCurrentThread()) {
			self = i;
			continue;
		}
		*markers[i] = false;
		stopped++;
	}
	scheduler.SetTargetThreads(self < threads.size() ? 1 : 0);
	if (stopped > 0) {
		scheduler.WakeAll();
	}
	// now join the stopped threads to ensure they are fully stopped before erasing them
	for (idx_t i = 0; i < threads.size(); i++) {
		if (i != self) {
			threads[i]->Join();
		}
	}
	// erase the threads/markers, keeping the calling worker (if any) as thread 0
	if (self < threads.size()) {
		auto kept_thread = std::move(threads[self]);
		auto kept_marker = std::move(markers[self]);
		threads.clear();
		markers.clear();
		// re-pin the survivor to index 0 so the pinned set stays contiguous with the new threads, which pin to
		// 1..N-1 below
		if (!available_cpus.empty()) {
			kept_thread->SetAffinity(available_cpus, 0);
		} else {
			kept_thread->SetAffinityAll(process_cpus);
		}
		threads.push_back(std::move(kept_thread));
		markers.push_back(std::move(kept_marker));
	} else {
		threads.clear();
		markers.clear();
	}

	if (threads.size() < new_thread_count) {
		// we are increasing the number of threads: launch them and run tasks on them
		idx_t create_new_threads = new_thread_count - threads.size();

		for (idx_t i = 0; i < create_new_threads; i++) {
			// launch a thread and assign it a cancellation marker
			auto marker = std::unique_ptr<std::atomic<bool>>(new std::atomic<bool>(true));
			std::unique_ptr<TaskSchedulerThread> thread_wrapper;
			try {
				thread_wrapper = std::make_unique<TaskSchedulerThread>(
				    [&scheduler, marker_ptr = marker.get()] { ThreadExecuteTasks(&scheduler, marker_ptr); });
				if (!available_cpus.empty()) {
					thread_wrapper->SetAffinity(available_cpus, threads.size());
				} else {
					thread_wrapper->SetAffinityAll(process_cpus);
				}
			} catch (std::exception &ex) {
				// thread constructor failed - this can happen when the system has too many threads allocated
				// in this case we cannot allocate more threads - stop launching them
				break;
			}
			threads.push_back(std::move(thread_wrapper));
			markers.push_back(std::move(marker));
		}
	}
	current_thread_count = threads.size() + external_threads;
	scheduler.SetTargetThreads(threads.size());
	// on destroy the scheduler flushes once after every pool is joined
	if (!destroy) {
		BlockAllocator::Get(db).FlushAll();
	}
#endif
}

}; // namespace duckdb
