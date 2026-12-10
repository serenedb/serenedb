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

#include <cstddef>
#include <cstdint>
#include <iresearch/common/types/string_type.hpp>
#include <string>
#include <utility>

#include "iresearch/utils/containers/tracked_buffer.hpp"
#include "iresearch/utils/regexp_utils.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"
#include "re2/re2.h"

namespace irs {

// A condition every term matched by a regexp satisfies, after Cox's trigram
// index query. `Literal` holds when `literal` is a substring of the term
// wrapped in the boundary byte on both sides.
struct GramNode {
  enum class Kind : uint8_t {
    All,
    None,
    Literal,
    And,
    Or,
  };

  Kind kind{Kind::All};
  duckdb::string_t literal{uint32_t{0}};
  containers::TrackedBuffer<GramNode> children;
  bool begin{false};
  bool end{false};
};

bool operator==(const GramNode& lhs, const GramNode& rhs) noexcept;

class GramQuery {
 public:
  using Kind = GramNode::Kind;

  explicit GramQuery(TrackedAllocator<> alloc) noexcept : _alloc{alloc} {}
  GramQuery(TrackedAllocator<> alloc, Kind kind) noexcept
    : _alloc{alloc}, _root{.kind = kind} {}
  GramQuery(TrackedAllocator<> alloc, GramNode root) noexcept
    : _alloc{alloc}, _root{std::move(root)} {}
  GramQuery(GramQuery&& other) noexcept;
  GramQuery& operator=(GramQuery&& other) noexcept;
  ~GramQuery();

  auto& operator*(this auto& self) noexcept { return self._root; }
  auto* operator->(this auto& self) noexcept { return &self._root; }

  GramNode Release() && noexcept;

  TrackedAllocator<> get_allocator() const noexcept { return _alloc; }

  bool operator==(const GramQuery& other) const noexcept {
    return _root == other._root;
  }

 private:
  TrackedAllocator<> _alloc;
  GramNode _root;
};

struct GramQueryLimits {
  size_t max_exact{7};
  size_t max_set{20};
  size_t max_class{100};
  size_t max_exact_runes{64};
  size_t max_leaves{64};
};

struct GramPlan {
  GramQuery query;
  bool exact{false};
};

re2::RE2::Options RegexpOptions(RegexpSyntax syntax, bool bytes,
                                TrackedAllocator<> alloc);

GramPlan ExtractGramQuery(bytes_view pattern, RegexpSyntax syntax,
                          size_t gram_size, byte_type boundary,
                          const GramQueryLimits& limits, bool bytes,
                          TrackedAllocator<> alloc);

size_t LeafCount(const GramQuery& query) noexcept;

std::string ToString(const GramQuery& query);

}  // namespace irs
