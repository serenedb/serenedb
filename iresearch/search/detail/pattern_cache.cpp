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

#include "iresearch/search/detail/pattern_cache.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/cleanup/cleanup.h>
#include <absl/hash/hash.h>

#include <array>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {
namespace {

constexpr size_t kLengthBytes = sizeof(uint32_t);

RegexpAcceptor::PartKind BytesPartKind(PatternKind kind) noexcept {
  switch (kind) {
    case PatternKind::RegexpPerlBytes:
      return RegexpAcceptor::PartKind::PerlBytes;
    case PatternKind::RegexpPosixEreBytes:
      return RegexpAcceptor::PartKind::PosixEreBytes;
    default:
      SDB_ASSERT(kind == PatternKind::WildcardBytes);
      return RegexpAcceptor::PartKind::WildcardBytes;
  }
}

std::shared_ptr<const RegexpAcceptor> Compile(bytes_view pattern,
                                              PatternKind kind,
                                              TrackedAllocator<> alloc) {
  if (kind == PatternKind::Wildcard) {
    return MakeTrackedShared<const RegexpAcceptor>(
      alloc, alloc, RegexpAcceptor::WildcardTag{}, pattern);
  }
  if (kind == PatternKind::Union) {
    const auto parts = UnionParts(pattern, alloc);
    return MakeTrackedShared<const RegexpAcceptor>(alloc, alloc,
                                                   std::span{parts});
  }
  if (kind == PatternKind::WildcardBytes ||
      kind == PatternKind::RegexpPerlBytes ||
      kind == PatternKind::RegexpPosixEreBytes) {
    const RegexpAcceptor::Part parts[]{{BytesPartKind(kind), pattern}};
    return MakeTrackedShared<const RegexpAcceptor>(alloc, alloc,
                                                   std::span{parts});
  }
  SDB_ASSERT(kind == PatternKind::RegexpPerl ||
             kind == PatternKind::RegexpPosixEre);
  return MakeTrackedShared<const RegexpAcceptor>(alloc, alloc, pattern,
                                                 kind == PatternKind::RegexpPerl
                                                   ? RegexpSyntax::Perl
                                                   : RegexpSyntax::PosixEre);
}

duckdb::string_t StoredKey(TrackedAllocator<> alloc, PatternKind kind,
                           bytes_view pattern) {
  const auto size = static_cast<uint32_t>(1 + pattern.size());
  std::array<char, duckdb::string_t::INLINE_LENGTH> inlined;
  auto* data = size <= inlined.size()
                 ? inlined.data()
                 : static_cast<char*>(TrackedAllocate(alloc, size));
  data[0] = static_cast<char>(kind);
  absl::c_copy(ViewCast<char>(pattern), data + 1);
  return duckdb::string_t{data, size};
}

std::string_view PatternOf(const duckdb::string_t& key) noexcept {
  return key.AsView().substr(1);
}

uint8_t KindOf(const duckdb::string_t& key) noexcept {
  return static_cast<uint8_t>(key.GetData()[0]);
}

}  // namespace

void AppendUnionPart(TrackedBstring& key, RegexpAcceptor::PartKind kind,
                     bytes_view pattern) {
  key.push_back(static_cast<byte_type>(kind));
  const auto size = static_cast<uint32_t>(pattern.size());
  for (size_t i = 0; i != kLengthBytes; ++i) {
    key.push_back(static_cast<byte_type>(size >> (8 * i)));
  }
  key += pattern;
}

TrackedBstring UnionKey(std::span<const RegexpAcceptor::Part> parts,
                        TrackedAllocator<> alloc) {
  TrackedBstring key{TrackedAllocator<byte_type>{alloc}};
  for (const auto& part : parts) {
    AppendUnionPart(key, part.kind, part.pattern);
  }
  return key;
}

TrackedVector<RegexpAcceptor::Part> UnionParts(bytes_view key,
                                               TrackedAllocator<> alloc) {
  TrackedVector<RegexpAcceptor::Part> parts{
    TrackedAllocator<RegexpAcceptor::Part>{alloc}};
  while (key.size() > kLengthBytes) {
    const auto kind = static_cast<RegexpAcceptor::PartKind>(key[0]);
    uint32_t size = 0;
    for (size_t i = 0; i != kLengthBytes; ++i) {
      size |= uint32_t{key[1 + i]} << (8 * i);
    }
    key.remove_prefix(1 + kLengthBytes);
    SDB_ASSERT(size <= key.size());
    parts.push_back({kind, key.substr(0, size)});
    key.remove_prefix(size);
  }
  SDB_ASSERT(key.empty());
  return parts;
}

std::string DescribeUnion(bytes_view key, TrackedAllocator<> alloc) {
  std::string out;
  for (const auto& part : UnionParts(key, alloc)) {
    if (!out.empty()) {
      out.push_back('|');
    }
    const auto chars = ViewCast<char>(part.pattern);
    switch (part.kind) {
      case RegexpAcceptor::PartKind::Perl:
      case RegexpAcceptor::PartKind::PosixEre:
      case RegexpAcceptor::PartKind::PerlBytes:
      case RegexpAcceptor::PartKind::PosixEreBytes:
        out.append("(?:").append(chars).append(")");
        break;
      case RegexpAcceptor::PartKind::Prefix:
        out.append(chars).push_back('%');
        break;
      case RegexpAcceptor::PartKind::Term:
      case RegexpAcceptor::PartKind::Wildcard:
      case RegexpAcceptor::PartKind::WildcardBytes:
        out.append(chars);
        break;
    }
  }
  return out;
}

PatternCache& PatternCache::Instance() {
  static absl::NoDestructor<PatternCache> cache{GlobalAccount()};
  return *cache;
}

std::shared_ptr<const RegexpAcceptor> PatternCache::Get(
  bytes_view pattern, PatternKind kind, TrackedAllocator<> alloc) {
  if (_capacity.load(std::memory_order_relaxed) == 0) {
    return Compile(pattern, kind, alloc);
  }
  const PatternKey key{kind, pattern};
  {
    absl::MutexLock lock{&_mutex};
    if (const auto it = _index.find(key); it != _index.end()) {
      return TouchLocked(*it);
    }
  }

  auto acceptor = Compile(pattern, kind, _alloc);
  const size_t bytes = acceptor->MemoryUsage() + 1 + pattern.size();

  absl::MutexLock lock{&_mutex};
  if (const auto it = _index.find(key); it != _index.end()) {
    return TouchLocked(*it);
  }
  if (_capacity.load(std::memory_order_relaxed) == 0) {
    return acceptor;
  }
  const TrackedAllocator<> index_alloc{_budget};
  const auto stored = StoredKey(index_alloc, kind, pattern);
  absl::Cleanup drop = [&] noexcept {
    containers::FreeString(index_alloc, stored);
  };
  auto& node =
    *_index.try_emplace(stored, Entry{.acceptor = acceptor, .bytes = bytes})
       .first;
  std::move(drop).Cancel();
  PushFront(node);
  _bytes += bytes;
  EvictLocked();
  return acceptor;
}

PatternCache::~PatternCache() { ClearLocked(); }

size_t PatternCache::KeyHash::operator()(PatternKey key) const noexcept {
  return absl::HashOf(static_cast<uint8_t>(key.kind),
                      ViewCast<char>(key.pattern));
}

size_t PatternCache::KeyHash::operator()(
  const duckdb::string_t& key) const noexcept {
  return absl::HashOf(KindOf(key), PatternOf(key));
}

bool PatternCache::KeyEq::operator()(const duckdb::string_t& lhs,
                                     PatternKey rhs) const noexcept {
  return KindOf(lhs) == static_cast<uint8_t>(rhs.kind) &&
         PatternOf(lhs) == ViewCast<char>(rhs.pattern);
}

void PatternCache::Unlink(Node& node) noexcept {
  auto& entry = node.second;
  (entry.prev ? entry.prev->second.next : _head) = entry.next;
  (entry.next ? entry.next->second.prev : _tail) = entry.prev;
  entry.prev = nullptr;
  entry.next = nullptr;
}

void PatternCache::PushFront(Node& node) noexcept {
  node.second.next = _head;
  (_head ? _head->second.prev : _tail) = &node;
  _head = &node;
}

std::shared_ptr<const RegexpAcceptor> PatternCache::TouchLocked(Node& node) {
  Unlink(node);
  PushFront(node);
  auto& entry = node.second;
  const size_t bytes = entry.acceptor->MemoryUsage() + node.first.GetSize();
  _bytes = _bytes - entry.bytes + bytes;
  entry.bytes = bytes;
  auto acceptor = entry.acceptor;
  EvictLocked();
  return acceptor;
}

void PatternCache::EvictLocked() {
  while (_bytes > _capacity.load(std::memory_order_relaxed) && _tail) {
    auto& victim = *_tail;
    _bytes -= victim.second.bytes;
    Unlink(victim);
    const auto key = victim.first;
    _index.erase(key);
    containers::FreeString(TrackedAllocator<>{_budget}, key);
  }
}

void PatternCache::ClearLocked() noexcept {
  const TrackedAllocator<> alloc{_budget};
  for (const auto& [key, entry] : _index) {
    containers::FreeString(alloc, key);
  }
  _index.clear();
  _head = nullptr;
  _tail = nullptr;
  _bytes = 0;
}

void PatternCache::SetCapacity(size_t bytes) {
  absl::MutexLock lock{&_mutex};
  _capacity.store(bytes, std::memory_order_relaxed);
  EvictLocked();
}

size_t PatternCache::Capacity() const {
  return _capacity.load(std::memory_order_relaxed);
}

size_t PatternCache::Bytes() const {
  absl::MutexLock lock{&_mutex};
  return _bytes;
}

size_t PatternCache::Size() const {
  absl::MutexLock lock{&_mutex};
  return _index.size();
}

void PatternCache::Clear() {
  absl::MutexLock lock{&_mutex};
  ClearLocked();
}

}  // namespace irs
