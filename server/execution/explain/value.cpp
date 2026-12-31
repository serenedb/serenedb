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

#include "server/execution/explain/value.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/string/util.hpp"

namespace duckdb {

ExplainValue::ExplainValue(ExplainNode node)
  : structured(std::make_shared<ExplainNode>(std::move(node))) {}

ExplainValue ExplainValue::Timing(double seconds) {
  ExplainValue result(StringUtil::FormatTiming(seconds));
  result.timing = true;
  return result;
}

ExplainValue ExplainValue::Section(ExplainNode node) {
  ExplainValue result(std::move(node));
  result.section = true;
  return result;
}

static void FlattenExplainNode(const ExplainNode& node, idx_t depth,
                               std::string& result) {
  std::string indent(depth * 2, ' ');
  absl::StrAppend(
    &result, result.empty() ? "" : "\n", indent, node.label,
    absl::StrJoin(node.attributes, "", [&](std::string* out, const auto& attr) {
      absl::StrAppend(out, "\n", indent, "  ", attr.first, ": ",
                      attr.second.ToString());
    }));
  for (auto& child : node.children) {
    FlattenExplainNode(child, depth + 1, result);
  }
}

std::string ExplainValue::ToString() const {
  if (!structured) {
    return scalar;
  }
  if (!section) {
    std::string result;
    FlattenExplainNode(*structured, 0, result);
    return result;
  }
  auto result = absl::StrJoin(
    structured->attributes, "\n", [](std::string* out, const auto& attr) {
      absl::StrAppend(out, attr.first, ": ", attr.second.ToString());
    });
  for (auto& child : structured->children) {
    FlattenExplainNode(child, 0, result);
  }
  return result;
}

InsertionOrderPreservingMap<ExplainValue> ToExplainValues(
  InsertionOrderPreservingMap<std::string> params) {
  InsertionOrderPreservingMap<ExplainValue> result;
  result.reserve(params.size());
  for (auto& [name, value] : params) {
    result.insert(std::move(name), std::move(value));
  }
  return result;
}

}  // namespace duckdb
