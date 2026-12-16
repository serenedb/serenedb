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

#include <bit>
#include <cstdint>
#include <iresearch/common/types/string_type.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <variant>

#include "iresearch/index/field_meta.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::explain {

using Value = std::variant<score_t, uint64_t>;

enum class Role : uint8_t {
  Input,
  Part,
  Weight,
  Match,
  Sum,
  Max,
};

struct PhrasePosition {
  int64_t gap_min = 0;
  std::optional<int64_t> gap_max = 0;
  std::span<const duckdb::string_t> terms;
};

struct SubjectView {
  field_id field = field_limits::invalid();
  DictRef dict;
  std::span<const duckdb::string_t> terms;
  std::span<const PhrasePosition> phrase;
  uint32_t slop = 0;
};

struct Node {
  Role role = Role::Input;
  std::string_view key;
  Value value = score_t{0};
  std::string_view expression;
  std::string_view note;
  std::string_view scorer;
  SubjectView subject;
  std::span<Node> details;
  ArenaAllocator* arena = nullptr;
};

inline bool HasSubject(const Node& node) noexcept {
  return field_limits::valid(node.subject.field);
}

inline bool IsGroup(const Node& node) noexcept {
  return node.role == Role::Sum || node.role == Role::Max;
}

inline Node& AddChild(Node& parent, const Node& child) {
  static constexpr size_t kFirstCapacity = 4;
  SDB_ASSERT(parent.arena);
  const auto size = parent.details.size();
  auto* data = parent.details.data();
  if (size == 0 || (size >= kFirstCapacity && std::has_single_bit(size))) {
    const auto capacity = size == 0 ? kFirstCapacity : 2 * size;
    data = reinterpret_cast<Node*>(parent.arena->Reallocate(
      data, size * sizeof(Node), capacity * sizeof(Node), alignof(Node)));
  }
  auto* added = std::construct_at(data + size, child);
  added->arena = parent.arena;
  parent.details = {data, size + 1};
  return *added;
}

inline Node& AddDetail(Node& parent, std::string_view key, Value value) {
  return AddChild(parent, {.key = key, .value = value});
}

inline Node& AddPart(Node& parent, SubjectView subject) {
  return AddChild(parent, {.role = Role::Part, .subject = subject});
}

class Explainer {
 public:
  virtual ~Explainer() = default;

  virtual Node Explain(ArenaAllocator& arena, doc_id_t doc,
                       std::optional<score_t> returned) = 0;
};

}  // namespace irs::explain
