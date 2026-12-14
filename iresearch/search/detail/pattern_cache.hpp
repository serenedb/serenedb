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
#include <iresearch/common/types/string_type.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/regexp_acceptor.hpp"
#include "iresearch/utils/regexp_utils.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

enum class PatternKind : uint8_t {
  RegexpPerl,
  RegexpPosixEre,
  Wildcard,
  Fused,
  Union,
  RegexpPerlBytes,
  RegexpPosixEreBytes,
  WildcardBytes,
};

constexpr PatternKind RegexpPattern(RegexpSyntax syntax,
                                    bool bytes = false) noexcept {
  if (bytes) {
    return syntax == RegexpSyntax::Perl ? PatternKind::RegexpPerlBytes
                                        : PatternKind::RegexpPosixEreBytes;
  }
  return syntax == RegexpSyntax::Perl ? PatternKind::RegexpPerl
                                      : PatternKind::RegexpPosixEre;
}

constexpr PatternKind WildcardPattern(bool bytes) noexcept {
  return bytes ? PatternKind::WildcardBytes : PatternKind::Wildcard;
}

void AppendUnionPart(TrackedBstring& key, RegexpAcceptor::PartKind kind,
                     bytes_view pattern);
TrackedBstring UnionKey(std::span<const RegexpAcceptor::Part> parts,
                        TrackedAllocator<> alloc);
TrackedVector<RegexpAcceptor::Part> UnionParts(bytes_view key,
                                               TrackedAllocator<> alloc);
std::string DescribeUnion(bytes_view key, TrackedAllocator<> alloc);

class PatternCache {
 public:
  static constexpr size_t kDefaultCapacity = 0;

  static PatternCache& Instance();

  explicit PatternCache(TrackedAllocator<> alloc) noexcept
    : _alloc{alloc}, _budget{alloc} {}

  ~PatternCache();

  std::shared_ptr<const RegexpAcceptor> Get(bytes_view pattern,
                                            PatternKind kind,
                                            TrackedAllocator<> alloc);

  void SetCapacity(size_t bytes);
  size_t Capacity() const;
  size_t Bytes() const;
  size_t Size() const;
  void Clear();

 private:
  struct PatternKey {
    PatternKind kind;
    bytes_view pattern;
  };

  struct KeyHash {
    using is_transparent = void;

    size_t operator()(PatternKey key) const noexcept;
    size_t operator()(const duckdb::string_t& key) const noexcept;
  };

  struct KeyEq {
    using is_transparent = void;

    bool operator()(const duckdb::string_t& lhs,
                    const duckdb::string_t& rhs) const noexcept {
      return lhs == rhs;
    }
    bool operator()(const duckdb::string_t& lhs, PatternKey rhs) const noexcept;
    bool operator()(PatternKey lhs,
                    const duckdb::string_t& rhs) const noexcept {
      return (*this)(rhs, lhs);
    }
  };

  struct Entry;
  using Node = std::pair<const duckdb::string_t, Entry>;

  struct Entry {
    std::shared_ptr<const RegexpAcceptor> acceptor;
    size_t bytes = 0;
    Node* prev = nullptr;
    Node* next = nullptr;
  };

  using Index = containers::NodeHashMap<duckdb::string_t, Entry, KeyHash, KeyEq,
                                        TrackedAllocator<Node>>;

  void Unlink(Node& node) noexcept ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void PushFront(Node& node) noexcept ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::shared_ptr<const RegexpAcceptor> TouchLocked(Node& node)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void EvictLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void ClearLocked() noexcept ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  mutable absl::Mutex _mutex;
  TrackedAllocator<> _alloc;
  LocalBudget _budget;
  Node* _head ABSL_GUARDED_BY(_mutex) = nullptr;
  Node* _tail ABSL_GUARDED_BY(_mutex) = nullptr;
  Index _index ABSL_GUARDED_BY(_mutex){TrackedAllocator<Node>{_budget}};
  std::atomic_size_t _capacity{kDefaultCapacity};
  size_t _bytes ABSL_GUARDED_BY(_mutex) = 0;
};

}  // namespace irs
