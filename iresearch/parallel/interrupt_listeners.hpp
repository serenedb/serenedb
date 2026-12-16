//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/interrupt_listeners.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>
#include <vector>

namespace duckdb {

class InterruptListener {
public:
	virtual void Interrupted() noexcept = 0;

protected:
	~InterruptListener() = default;
};

class InterruptListeners {
public:
	void Interrupt();
	void Clear();
	void Listen(InterruptListener &listener);
	void Unlisten(InterruptListener &listener);
	//! Waits for [duration] or an interrupt, whichever comes first: false on an interrupt
	bool Sleep(absl::Duration duration);

private:
	absl::Mutex lock;
	bool interrupted ABSL_GUARDED_BY(lock) = false;
	std::vector<InterruptListener *> listeners ABSL_GUARDED_BY(lock);
};

} // namespace duckdb
