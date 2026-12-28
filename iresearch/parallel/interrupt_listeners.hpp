////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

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
  void Listen(InterruptListener& listener);
  void Unlisten(InterruptListener& listener);
  //! Waits for [duration] or an interrupt, whichever comes first: false on an
  //! interrupt
  bool Sleep(absl::Duration duration);

 private:
  absl::Mutex lock;
  bool interrupted ABSL_GUARDED_BY(lock) = false;
  std::vector<InterruptListener*> listeners ABSL_GUARDED_BY(lock);
};

//! Raises a flag under [lock] when [listeners] fire while it lives, so that a
//! wait on [lock] can end on an interrupt. Without listeners it never rises.
//! [lock] is not held while it is created or destroyed: the listeners take it
//! under their own lock
class InterruptFlag final : public InterruptListener {
 public:
  InterruptFlag(InterruptListeners* listeners_p, absl::Mutex& lock_p)
    : listeners(listeners_p), lock(lock_p) {
    if (listeners) {
      listeners->Listen(*this);
    }
  }
  ~InterruptFlag() {
    if (listeners) {
      listeners->Unlisten(*this);
    }
  }
  InterruptFlag(const InterruptFlag&) = delete;
  InterruptFlag& operator=(const InterruptFlag&) = delete;

  void Interrupted() noexcept final {
    absl::MutexLock guard(&lock);
    raised = true;
  }

  //! Read under [lock]
  bool Raised() const { return raised; }

 private:
  InterruptListeners* listeners;
  absl::Mutex& lock;
  bool raised = false;
};

}  // namespace duckdb
