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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/object.hpp"
#include "catalog/oid.hpp"

namespace sdb::catalog {

struct PublishedIndex {
  bool operator==(const PublishedIndex&) const = default;

  std::string name;
  std::string definition;
};

struct IndexCopy {
  bool operator==(const IndexCopy&) const = default;

  PublishedIndex index;
  Oid created = 0;
};

struct TableProgress {
  bool operator==(const TableProgress&) const = default;

  PublishedTable table;
  uint64_t position = 0;
  char state = 'i';
  bool gone = false;
  Oid created = 0;
  std::vector<std::string> source;
  std::vector<IndexCopy> indexes;
};

struct ProgressValue {
  const TableProgress* Find(const PublishedTable& table) const noexcept;

  uint64_t position = 0;
  uint64_t skip = 0;
  std::shared_ptr<const std::vector<TableProgress>> tables;
  bool enabled = true;
};

template<typename T>
struct ProgressSwap {
  std::optional<T> expected;
  T value{};
};

struct ProgressChange {
  void Merge(ProgressChange&& later);

  std::optional<uint64_t> position;
  std::optional<ProgressSwap<uint64_t>> skip;
  std::optional<ProgressSwap<bool>> enabled;
  bool assign = false;
  std::vector<TableProgress> tables;
};

ProgressChange Decide(const ProgressValue& value, ProgressChange change);
ProgressValue Apply(const ProgressValue& value, const ProgressChange& change);

class Progress : public Running {
 public:
  explicit Progress(ProgressValue value);

  ProgressValue Newest() const ABSL_LOCKS_EXCLUDED(_mutex);
  ProgressValue At(Tick commit) const ABSL_LOCKS_EXCLUDED(_mutex);

  absl::Mutex& Mutex() const noexcept ABSL_LOCK_RETURNED(_mutex) {
    return _mutex;
  }
  const ProgressValue& Head() const noexcept
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    return _versions.back().value;
  }
  void Install(Tick commit, ProgressValue value)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  int32_t Holder() const noexcept { return _holder; }
  bool Hold(int32_t pid) noexcept {
    int32_t nobody = 0;
    return _holder.compare_exchange_strong(nobody, pid);
  }
  void LetGo() noexcept { _holder = 0; }

 private:
  static constexpr size_t kPruneAt = 16;

  struct Version {
    Tick commit = 0;
    ProgressValue value;
  };

  void Prune() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  std::atomic<int32_t> _holder = 0;
  mutable absl::Mutex _mutex;
  std::vector<Version> _versions ABSL_GUARDED_BY(_mutex);
  size_t _prune_at ABSL_GUARDED_BY(_mutex) = kPruneAt;
};

}  // namespace sdb::catalog
