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

#include "pg/tsdictionary_spec.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

#include "pg/option_help.h"
#include "pg/tokenizer_options.h"

namespace sdb::pg {
namespace {

std::string RenderDefault(const OptionInfo& info) {
  if (info.type == OptionInfo::Type::StringList) {
    return "[]";
  }
  return std::visit(
    [](const auto& value) -> std::string {
      using T = std::decay_t<decltype(value)>;
      if constexpr (std::is_same_v<T, std::string_view>) {
        return absl::StrCat("'", value, "'");
      } else if constexpr (std::is_same_v<T, bool>) {
        return value ? "true" : "false";
      } else if constexpr (std::is_same_v<T, char>) {
        return absl::StrCat("'", std::string_view{&value, 1}, "'");
      } else if constexpr (std::is_same_v<T, std::monostate>) {
        return {};
      } else {
        return absl::StrCat(value);
      }
    },
    info.default_value);
}

std::vector<std::string> Parameters(const OptionGroup& group) {
  std::vector<std::string> params;
  for (const auto& info : group.FlatOptions()) {
    if (info.type == OptionInfo::Type::Lambda) {
      params.emplace_back("lambda x: <predicate>");
      continue;
    }
    if (info.IsRequired()) {
      params.emplace_back(info.name);
      continue;
    }
    params.push_back(absl::StrCat(info.name, " := ", RenderDefault(info)));
  }
  return params;
}

std::string Signature(const OptionGroup& group) {
  auto params = Parameters(group);
  if (group.kind == TemplateKind::Wrapper) {
    params.insert(params.begin(), "<analyzer>");
  }
  const auto name = group.function.empty() ? group.name : group.function;
  return absl::StrCat(name, "(", absl::StrJoin(params, ", "), ")");
}

std::string FunctionSignature(const OptionGroup& group) {
  auto params = Parameters(group);
  const auto lambda = absl::c_find(params, "lambda x: <predicate>");
  if (lambda == params.end()) {
    params.insert(params.begin(), "value");
    return absl::StrCat(group.function, "(", absl::StrJoin(params, ", "), ")");
  }
  params.erase(lambda);
  params.insert(params.begin(), "value");
  return absl::StrCat(group.function, "(", absl::StrJoin(params, ", "), ") or ",
                      group.function, "(value, lambda x: <predicate>)");
}

void AppendDescriptions(std::string& out, std::span<const OptionInfo> options) {
  size_t width = 0;
  for (const auto& info : options) {
    width = std::max(width, info.name.size());
  }
  for (const auto& info : options) {
    absl::StrAppend(&out, "  ", info.name,
                    std::string(width - info.name.size() + 2, ' '),
                    info.description, "\n");
  }
}

}  // namespace

std::string FormatTSDictionaryHelp() {
  std::string out;
  absl::StrAppend(&out,
                  "CREATE TEXT SEARCH DICTIONARY <name> AS <analyzer> "
                  "[WITH (frequency, position, norm, offset)]\n",
                  "<analyzer> := <template>(<arguments>) | <analyzer> | "
                  "<analyzer> | [<analyzer>, ...] | <function>(<arguments>) | "
                  "(lambda <x>: <expression>) | <dictionary name>\n\n");
  for (const auto& group : tokenizer_options::kTokenizerSubgroups) {
    if (group.kind == TemplateKind::Features ||
        group.name == tokenizer_options::kSqlGroup.name) {
      continue;
    }
    if (group.name == tokenizer_options::kPipelineGroup.name) {
      absl::StrAppend(&out, "<analyzer> | <analyzer>\n",
                      "  chain: each stage re-analyzes the tokens of the "
                      "previous one\n\n");
      continue;
    }
    if (group.name == tokenizer_options::kUnionGroup.name) {
      absl::StrAppend(&out, "[<analyzer>, <analyzer>, ...]\n",
                      "  union: every branch analyzes the same input, the "
                      "tokens are merged\n\n");
      continue;
    }
    absl::StrAppend(&out, Signature(group), "\n");
    if (!group.function.empty()) {
      absl::StrAppend(&out, "  as a function: ", FunctionSignature(group),
                      "\n");
    }
    AppendDescriptions(out, group.FlatOptions());
    absl::StrAppend(&out, "\n");
  }
  absl::StrAppend(&out, "<function>(<arguments>)\n",
                  "  an SQL stage: the value is passed as the first "
                  "argument, so lower() folds case and string_split(',') "
                  "fans a value out into tokens\n\n");
  absl::StrAppend(&out, "(lambda <parameter>: <expression>)\n",
                  "  a lambda stage, for an expression the value does not "
                  "lead, as in (lambda x: x || '!')\n\n");
  absl::StrAppend(&out, "<dictionary name>\n",
                  "  a stored dictionary as a stage: its analyzer is copied "
                  "as it stands when the new dictionary is created\n\n");
  absl::StrAppend(&out, "WITH (frequency, position, norm, offset)\n");
  AppendDescriptions(out, tokenizer_options::kFeaturesOptions);
  return out;
}

}  // namespace sdb::pg
