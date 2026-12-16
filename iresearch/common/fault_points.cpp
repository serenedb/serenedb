#include "iresearch/common/fault_points.hpp"

#ifdef SDB_FAULT_INJECTION

#include "absl/algorithm/container.h"
#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "iresearch/parallel/task_scheduler.hpp"

#include <atomic>
#include <fast_float/fast_float.h>

namespace duckdb {

namespace {

struct Hits {
	uint64_t first = 0;
	uint64_t more = 0;
};

struct Countdown {
	std::string armed_as;
	Hits left;
};

struct Registry {
	absl::Mutex lock;
	absl::flat_hash_set<std::string> armed ABSL_GUARDED_BY(lock);
	absl::flat_hash_map<std::string, Countdown> countdowns ABSL_GUARDED_BY(lock);
	uint64_t clears ABSL_GUARDED_BY(lock) = 0;
	std::atomic<bool> any {false};

	void Refresh() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
		any.store(!armed.empty() || !countdowns.empty(), std::memory_order_relaxed);
	}
};

Registry &GetRegistry() {
	static absl::NoDestructor<Registry> registry;
	return *registry;
}

Hits HitsOf(std::string_view name) {
	const auto at = name.rfind('@');
	if (at == std::string_view::npos) {
		return {};
	}
	Hits hits;
	const auto *const end = name.data() + name.size();
	auto parsed = fast_float::from_chars(name.data() + at + 1, end, hits.first);
	if (parsed.ec == std::errc {} && parsed.ptr != end && *parsed.ptr == '+') {
		parsed = fast_float::from_chars(parsed.ptr + 1, end, hits.more);
	}
	return parsed.ec == std::errc {} && parsed.ptr == end ? hits : Hits {};
}

std::string_view PointOf(std::string_view name) {
	return name.substr(0, name.rfind('@'));
}

} // namespace

bool FaultPoints::Armed(std::string_view name) noexcept {
	auto &registry = GetRegistry();
	if (!registry.any.load(std::memory_order_relaxed)) {
		return false;
	}
	{
		const absl::ReaderMutexLock guard(&registry.lock);
		if (registry.armed.contains(name)) {
			return true;
		}
		if (!registry.countdowns.contains(name)) {
			return false;
		}
	}
	const absl::MutexLock guard(&registry.lock);
	const auto it = registry.countdowns.find(name);
	if (it == registry.countdowns.end()) {
		return false;
	}
	auto &[armed_as, left] = it->second;
	if (left.first == 0) {
		left.more--;
	} else if (--left.first != 0) {
		return false;
	} else {
		registry.armed.erase(armed_as);
	}
	if (left.more == 0) {
		registry.countdowns.erase(it);
		registry.Refresh();
	}
	return true;
}

bool FaultPoints::Arm(std::string_view name) {
	const auto hits = HitsOf(name);
	auto &registry = GetRegistry();
	const absl::MutexLock guard(&registry.lock);
	if (hits.first != 0 &&
	    !registry.countdowns.try_emplace(PointOf(name), Countdown {std::string {name}, hits}).second) {
		return false;
	}
	const bool added = registry.armed.emplace(name).second;
	registry.Refresh();
	return added;
}

bool FaultPoints::Disarm(std::string_view name) {
	auto &registry = GetRegistry();
	const absl::MutexLock guard(&registry.lock);
	const bool removed = registry.armed.erase(name) != 0;
	if (removed && HitsOf(name).first != 0) {
		registry.countdowns.erase(PointOf(name));
	}
	registry.Refresh();
	return removed;
}

void FaultPoints::Clear() noexcept {
	auto &registry = GetRegistry();
	const absl::MutexLock guard(&registry.lock);
	registry.armed.clear();
	registry.countdowns.clear();
	registry.clears++;
	registry.Refresh();
}

std::vector<std::string> FaultPoints::List() {
	auto &registry = GetRegistry();
	std::vector<std::string> names;
	{
		const absl::ReaderMutexLock guard(&registry.lock);
		names.assign(registry.armed.begin(), registry.armed.end());
	}
	absl::c_sort(names);
	return names;
}

void FaultPoints::WaitWhileArmed(std::string_view name) {
	if (!Armed(name)) {
		return;
	}
	TaskScheduler::BlockingScope blocking;
	auto &registry = GetRegistry();
	const absl::MutexLock guard(&registry.lock);
	const auto disarmed = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(registry.lock) {
		return !registry.armed.contains(name);
	};
	registry.lock.Await(absl::Condition(&disarmed));
}

void FaultPoints::ParkOnce(std::string_view name) {
	if (!Armed(name)) {
		return;
	}
	TaskScheduler::BlockingScope blocking;
	auto &registry = GetRegistry();
	const absl::MutexLock guard(&registry.lock);
	if (registry.armed.erase(name) == 0) {
		return;
	}
	registry.armed.emplace(absl::StrCat(name, ":parked"));
	const auto release = absl::StrCat(name, ":release");
	const auto clears = registry.clears;
	const auto released = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(registry.lock) {
		return registry.clears != clears || registry.armed.contains(release);
	};
	registry.lock.Await(absl::Condition(&released));
	registry.armed.erase(release);
	registry.Refresh();
}

} // namespace duckdb

#endif
