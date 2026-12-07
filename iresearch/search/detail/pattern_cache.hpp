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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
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

void AppendUnionPart(bstring& key, RegexpAcceptor::PartKind kind,
                     bytes_view pattern);
bstring UnionKey(std::span<const RegexpAcceptor::Part> parts);
std::vector<RegexpAcceptor::Part> UnionParts(bytes_view key);
std::string DescribeUnion(bytes_view key);

class PatternCache {
 public:
  static constexpr size_t kDefaultCapacity = 0;

  static PatternCache& Instance();

  ~PatternCache();

  std::shared_ptr<const RegexpAcceptor> Get(bytes_view pattern,
                                            PatternKind kind);

  void SetCapacity(size_t bytes);
  size_t Capacity() const;
  size_t Bytes() const;
  size_t Size() const;
  void Clear();

 private:
  struct Entry {
    std::string_view Key() const noexcept {
      return {reinterpret_cast<const char*>(this + 1), key_size};
    }

    Entry* prev;
    Entry* next;
    std::shared_ptr<const RegexpAcceptor> acceptor;
    size_t bytes;
    size_t key_size;
  };

  Entry* NewEntry(std::string_view key,
                  std::shared_ptr<const RegexpAcceptor> acceptor, size_t bytes);
  void DeleteEntry(Entry* entry) noexcept;
  void Unlink(Entry* entry) noexcept;
  void PushFront(Entry* entry) noexcept;
  std::shared_ptr<const RegexpAcceptor> TouchLocked(Entry* entry);
  void EvictLocked();
  void ClearLocked() noexcept;

  mutable std::mutex _mutex;
  LocalBudget _budget;
  Entry* _head = nullptr;
  Entry* _tail = nullptr;
  containers::TrackedFlatHashMap<std::string_view, Entry*> _index{
    TrackedAllocator<>{_budget}};
  std::atomic_size_t _capacity{kDefaultCapacity};
  size_t _bytes{0};
};

}  // namespace irs
