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

#include <absl/base/config.h>
#include <absl/base/optimization.h>

#include <cstdint>
#include <limits>

#include "iresearch/common/common.hpp"

#ifdef ABSL_HAVE_THREAD_SANITIZER
extern "C" uintptr_t __tsan_testonly_shadow_stack_current_size();
#endif

namespace duckdb {

class StackDepth {
 public:
  static void Check() {
    if (Exceeded()) [[unlikely]] {
      Throw();
    }
  }

  static void CheckLevels(idx_t levels) {
    if (levels > MAX_LEVELS) [[unlikely]] {
      Throw();
    }
  }

  static bool Exceeded() {
#ifdef ABSL_HAVE_THREAD_SANITIZER
    if (__tsan_testonly_shadow_stack_current_size() > TSAN_MAX_FRAMES) {
      return true;
    }
#endif
#ifdef SDB_FAULT_INJECTION
    if (SmallStack()) [[unlikely]] {
      return StackPointer() < SmallStackLimit();
    }
#endif
    return ABSL_PREDICT_FALSE(StackPointer() < limit) &&
           StackPointer() < Limit();
  }

 private:
  static uintptr_t StackPointer() {
    return reinterpret_cast<uintptr_t>(__builtin_stack_address());
  }

  static uintptr_t Limit();
  [[noreturn]] static void Throw();
#ifdef SDB_FAULT_INJECTION
  static bool SmallStack();
  static uintptr_t SmallStackLimit();
#endif

  static constexpr idx_t MAX_LEVELS = 10000;
  static constexpr uintptr_t UNREAD = std::numeric_limits<uintptr_t>::max();
#ifdef ABSL_HAVE_THREAD_SANITIZER
  static constexpr uintptr_t TSAN_MAX_FRAMES = 60000;
#endif

  static inline thread_local uintptr_t limit = UNREAD;
};

}  // namespace duckdb
