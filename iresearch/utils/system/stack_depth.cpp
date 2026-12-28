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

#include "iresearch/utils/system/stack_depth.hpp"

#include <pthread.h>

#include <algorithm>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/query_location.hpp"

namespace duckdb {
namespace {

constexpr idx_t SAFETY_MARGIN = 512 * 1024;
constexpr idx_t SMALL_STACK = 1024 * 1024;

struct ThreadStack {
  uintptr_t low = 0;
  idx_t size = 0;
};

ThreadStack CurrentThreadStack() {
  ThreadStack stack;
#if defined(__APPLE__)
  auto self = pthread_self();
  stack.size = pthread_get_stacksize_np(self);
  stack.low =
    reinterpret_cast<uintptr_t>(pthread_get_stackaddr_np(self)) - stack.size;
#elif defined(__linux__)
  pthread_attr_t attributes;
  if (pthread_getattr_np(pthread_self(), &attributes) != 0) {
    return stack;
  }
  void* address = nullptr;
  size_t size = 0;
  if (pthread_attr_getstack(&attributes, &address, &size) == 0) {
    stack = {reinterpret_cast<uintptr_t>(address), size};
  }
  pthread_attr_destroy(&attributes);
#endif
  return stack;
}

}  // namespace

uintptr_t StackDepth::Limit() {
  if (limit == UNREAD) {
    auto stack = CurrentThreadStack();
    limit =
      stack.size == 0
        ? 0
        : stack.low + std::clamp(SAFETY_MARGIN, stack.size / 4, stack.size / 2);
  }
  return limit;
}

void StackDepth::Throw() {
  throw Exception(
    Exception::InitializeExtraInfo("STATEMENT_TOO_COMPLEX", QueryLocation()),
    ExceptionType::OBJECT_SIZE, "stack depth limit exceeded");
}

#ifdef SDB_FAULT_INJECTION
bool StackDepth::SmallStack() {
  SDB_IF_FAILURE("small_stack") { return true; }
  return false;
}

uintptr_t StackDepth::SmallStackLimit() {
  static thread_local uintptr_t small_limit = UNREAD;
  if (small_limit == UNREAD) {
    auto stack = CurrentThreadStack();
    small_limit =
      stack.size <= SMALL_STACK ? 0 : stack.low + stack.size - SMALL_STACK;
  }
  return small_limit;
}
#endif

}  // namespace duckdb
