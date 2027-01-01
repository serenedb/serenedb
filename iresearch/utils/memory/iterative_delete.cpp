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

#include "iresearch/utils/memory/iterative_delete.hpp"

#include <vector>

namespace duckdb {
namespace {

struct PendingDelete {
  const void* node;
  void (*destroy)(const void* node);
};

thread_local std::vector<PendingDelete>* pending_deletes = nullptr;

}  // namespace

void DeleteIteratively(const void* node,
                       void (*destroy)(const void* node)) noexcept {
  if (pending_deletes) {
    pending_deletes->push_back({node, destroy});
    return;
  }
  std::vector<PendingDelete> pending{{node, destroy}};
  pending_deletes = &pending;
  while (!pending.empty()) {
    const auto next = pending.back();
    pending.pop_back();
    next.destroy(next.node);
  }
  pending_deletes = nullptr;
}

}  // namespace duckdb
