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

#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/index/path_fields.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

inline constexpr size_t kMaxPathBytes = 4096;

inline constexpr byte_type kPathStepEnd = 0;
inline constexpr byte_type kPathEscape = 1;
inline constexpr byte_type kPathEscapedEnd = 1;
inline constexpr byte_type kPathEscapedEscape = 2;
inline constexpr byte_type kPathArrayStep[] = {kPathEscape, kPathStepEnd};
inline constexpr byte_type kPathDescendantStep[] = {kPathEscape, 3};

size_t KeyStepSize(std::string_view key) noexcept;
byte_type* WriteKeyStep(byte_type* out, std::string_view key) noexcept;

void AppendKeyStep(bstring& path, std::string_view key);
void AppendArrayStep(bstring& path);
void AppendDescendantStep(bstring& path);

bool HasArrayStep(bytes_view path) noexcept;
bool HasDescendantStep(bytes_view path) noexcept;
bytes_view WithoutDescendantStep(bytes_view path) noexcept;

std::string PathText(bytes_view path);

struct PathMember {
  uint32_t object;
  std::string_view key;

  bool operator==(const PathMember&) const = default;
};

template<typename H>
H AbslHashValue(H h, const PathMember& member) {
  return H::combine(std::move(h), member.object, member.key);
}

class PathTree {
 public:
  static constexpr uint32_t kNoNode = std::numeric_limits<uint32_t>::max();

  explicit PathTree(duckdb::Allocator& allocator) : _bytes{allocator} {}

  uint32_t Root(field_id root);
  uint32_t Member(uint32_t object, std::string_view key);
  uint32_t MemberAfter(uint32_t object, uint32_t previous,
                       std::string_view key) {
    const bool first = previous == kNoNode;
    const auto guess = first ? _nodes[object].first : _nodes[previous].next;
    if (guess != kNoNode && _nodes[guess].key == key) [[likely]] {
      return guess;
    }
    const auto member = Member(object, key);
    (first ? _nodes[object].first : _nodes[previous].next) = member;
    return member;
  }
  uint32_t Elements(uint32_t array);

  uint64_t NextObject() noexcept { return ++_objects; }
  bool FirstIn(uint64_t object, uint32_t member) noexcept {
    return std::exchange(_nodes[member].object, object) != object;
  }

  bool ThroughArray(uint32_t node) const noexcept {
    return _nodes[node].through_array;
  }
  uint32_t Size() const noexcept {
    return static_cast<uint32_t>(_nodes.size());
  }
  size_t Memory() const noexcept;
  void Clear() noexcept;

  void ReadKey(uint32_t node, bstring& key) const;
  PathKeys KeysOf(std::vector<uint32_t> nodes) const;

 private:
  struct Node {
    std::string_view key;
    uint64_t object = 0;
    uint32_t parent;
    uint32_t elements = kNoNode;
    uint32_t first = kNoNode;
    uint32_t next = kNoNode;
    uint16_t depth;
    uint16_t bytes;
    bool through_array;
  };
  static_assert(sizeof(field_id) + kMaxPathBytes <=
                std::numeric_limits<uint16_t>::max());

  bool IsElements(uint32_t node) const noexcept {
    const auto parent = _nodes[node].parent;
    return parent != kNoNode && _nodes[parent].elements == node;
  }
  uint32_t AddNode(uint32_t parent, std::string_view key, size_t step,
                   bool elements);
  bool StepBefore(uint32_t lhs, uint32_t rhs) const noexcept;
  bool Before(uint32_t lhs, uint32_t rhs) const noexcept;

  duckdb::ArenaAllocator _bytes;
  std::vector<Node> _nodes;
  containers::FlatHashMap<PathMember, uint32_t> _members;
  containers::FlatHashMap<field_id, uint32_t> _roots;
  uint64_t _objects = 0;
};

}  // namespace irs
