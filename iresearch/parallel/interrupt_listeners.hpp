//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/interrupt_listeners.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/synchronization/mutex.h>
#include <memory>

#include "iresearch/common/optional_idx.hpp"

namespace duckdb {

class InterruptListener {
public:
	virtual void Interrupted() noexcept = 0;

protected:
	~InterruptListener() = default;
};

class InterruptListeners {
public:
	InterruptListeners();

	void Interrupt();
	void Clear();
	//! Interrupts whoever listens from now on when [ticks] pass
	void SetDeadline(optional_idx ticks);
	//! Whether a listener would be interrupted at once
	bool Raised();
	void Listen(InterruptListener &listener);
	void Unlisten(InterruptListener &listener);
	//! Waits for [duration] or an interrupt, whichever comes first: false on an interrupt
	bool Sleep(absl::Duration duration);

private:
	struct State;

	const std::shared_ptr<State> state;
};

//! Raises a flag under [lock] when [listeners] fire while it lives, so that a wait on [lock] can end on an interrupt.
//! Without listeners it never rises. [lock] is not held while it is created or destroyed: the listeners take it under
//! their own lock
class InterruptFlag final : public InterruptListener {
public:
	InterruptFlag(InterruptListeners *listeners_p, absl::Mutex &lock_p) : listeners(listeners_p), lock(lock_p) {
		if (listeners) {
			listeners->Listen(*this);
		}
	}
	~InterruptFlag() {
		if (listeners) {
			listeners->Unlisten(*this);
		}
	}
	InterruptFlag(const InterruptFlag &) = delete;
	InterruptFlag &operator=(const InterruptFlag &) = delete;

	void Interrupted() noexcept final {
		absl::MutexLock guard(&lock);
		raised = true;
	}

	//! Read under [lock]
	bool Raised() const {
		return raised;
	}

private:
	InterruptListeners *listeners;
	absl::Mutex &lock;
	bool raised = false;
};

} // namespace duckdb
