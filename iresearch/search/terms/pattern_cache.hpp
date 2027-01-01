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
#include <list>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/automaton/regexp_acceptor.hpp"
#include "iresearch/utils/automaton/regexp_pattern.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/string/string.hpp"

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

void AppendUnionPart(bstring& key, RegexpAcceptor::PartKind kind,
                     bytes_view pattern);
bstring UnionKey(std::span<const RegexpAcceptor::Part> parts);
std::vector<RegexpAcceptor::Part> UnionParts(bytes_view key);
std::string DescribeUnion(bytes_view key);

class PatternCache {
 public:
  static constexpr size_t kDefaultCapacity = 0;

  static PatternCache& Instance();

  std::shared_ptr<const RegexpAcceptor> Get(bytes_view pattern,
                                            PatternKind kind);

  void SetCapacity(size_t bytes);
  size_t Capacity() const { return _capacity.load(std::memory_order_relaxed); }
  size_t Bytes() const;
  size_t Size() const;
  void Clear();

 private:
  struct Entry {
    std::string key;
    std::shared_ptr<const RegexpAcceptor> acceptor;
    size_t bytes;
  };

  using Entries = std::list<Entry>;

  std::shared_ptr<const RegexpAcceptor> FindLocked(std::string_view key)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::shared_ptr<const RegexpAcceptor> TouchLocked(Entries::iterator entry)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void EvictLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  mutable absl::Mutex _mutex;
  Entries _entries ABSL_GUARDED_BY(_mutex);
  containers::FlatHashMap<std::string_view, Entries::iterator> _index
    ABSL_GUARDED_BY(_mutex);
  containers::FlatHashMap<std::string, std::weak_ptr<const RegexpAcceptor>>
    _used ABSL_GUARDED_BY(_mutex);
  size_t _sweep_at ABSL_GUARDED_BY(_mutex) = 0;
  std::atomic_size_t _capacity{kDefaultCapacity};
  size_t _bytes ABSL_GUARDED_BY(_mutex) = 0;
};

}  // namespace irs
