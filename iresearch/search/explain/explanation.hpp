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
#include <optional>
#include <span>
#include <string_view>
#include <variant>
#include <vector>

#include "iresearch/index/field_meta.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/string.hpp"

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
  std::vector<bstring> terms;
};

struct SubjectView {
  field_id field = field_limits::invalid();
  DictRef dict;
  uint32_t slop = 0;
  uint32_t max_width = 0;
  std::span<const bstring> terms;
  std::span<const PhrasePosition> phrase;
};

struct Subject {
  field_id field = field_limits::invalid();
  DictRef dict;
  uint32_t slop = 0;
  uint32_t max_width = 0;
  std::vector<bstring> terms;
  std::vector<PhrasePosition> phrase;
};

inline SubjectView ViewOf(const Subject& subject) noexcept {
  return {
    .field = subject.field,
    .dict = subject.dict,
    .slop = subject.slop,
    .max_width = subject.max_width,
    .terms = subject.terms,
    .phrase = subject.phrase,
  };
}

struct Node {
  Role role = Role::Input;
  std::string_view key;
  Value value = score_t{0};
  std::string_view expression;
  std::string_view note;
  std::string_view scorer;
  SubjectView subject;
  std::vector<Node> details;
};

inline bool HasSubject(const Node& node) noexcept {
  return field_limits::valid(node.subject.field);
}

inline bool IsGroup(const Node& node) noexcept {
  return node.role == Role::Sum || node.role == Role::Max;
}

inline Node& AddDetail(Node& parent, std::string_view key, Value value) {
  return parent.details.emplace_back(Node{.key = key, .value = value});
}

inline Node& AddPart(Node& parent, SubjectView subject) {
  return parent.details.emplace_back(
    Node{.role = Role::Part, .subject = subject});
}

class Explainer {
 public:
  virtual ~Explainer() = default;

  virtual Node Explain(doc_id_t doc, std::optional<score_t> returned) = 0;
};

}  // namespace irs::explain
