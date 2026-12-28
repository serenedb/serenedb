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

#include "server/function/builtin/list.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <string>
#include <utility>
#include <vector>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate/nested/functions.hpp"
#include "server/function/aggregate/regression/functions.hpp"
#include "server/function/aggregate/variant/functions.hpp"
#include "server/function/scalar/array/functions.hpp"
#include "server/function/scalar/bit/functions.hpp"
#include "server/function/scalar/blob/functions.hpp"
#include "server/function/scalar/comparison/functions.hpp"
#include "server/function/scalar/compressed_materialization/functions.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/debug/functions.hpp"
#include "server/function/scalar/enum/functions.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/math/functions.hpp"
#include "server/function/scalar/operator/functions.hpp"
#include "server/function/scalar/random/functions.hpp"
#include "server/function/scalar/sequence/functions.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/function/scalar/system/functions.hpp"
#include "server/function/scalar/tablefilter/functions.hpp"
#include "server/function/scalar/union/functions.hpp"
#include "server/function/scalar/variant/functions.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/window/functions.hpp"

namespace duckdb {
namespace {

using sdb::catalog::FunctionDescription;

constexpr StaticFunction kStaticFunctions[] = {
#include "server/function/builtin/list.gen.inc"
};

std::vector<std::string_view> SplitParts(std::string_view text,
                                         char separator) {
  return text.empty() ? std::vector<std::string_view>{}
                      : absl::StrSplit(text, separator);
}

bool IsWord(std::string_view name) {
  return !name.empty() && absl::ascii_isalpha(name.front());
}

std::string_view PartOf(const std::vector<std::string_view>& parts,
                        size_t variant) {
  return variant < parts.size() ? parts[variant]
         : parts.size() == 1    ? parts.front()
                                : std::string_view{};
}

std::vector<std::string> ExamplesOf(const StaticFunction& function,
                                    std::string_view text) {
  const auto all = SplitParts(text, '\2');
  std::vector<std::string> examples;
  for (const auto example : all) {
    if (example.starts_with(function.name) ||
        (!IsWord(function.name) && example.contains(function.name))) {
      examples.emplace_back(example);
    }
  }
  if (examples.empty() && IsWord(function.alias_of) && IsWord(function.name)) {
    for (const auto example : all) {
      if (example.starts_with(function.alias_of)) {
        examples.push_back(absl::StrCat(
          function.name, example.substr(function.alias_of.size())));
      }
    }
  }
  if (examples.empty()) {
    examples.assign(all.begin(), all.end());
  }
  return examples;
}

FunctionDescription Describe(const StaticFunction& function,
                             std::string_view parameters, size_t variant) {
  FunctionDescription result;
  for (const auto& parameter :
       StringUtil::SplitWithParentheses(parameters, ',')) {
    const std::pair<std::string_view, std::string_view> parts =
      absl::StrSplit(parameter, absl::MaxSplits("::", 1));
    result.parameter_types.push_back(parts.second.empty()
                                       ? LogicalType::ANY
                                       : LogicalType::FromText(parts.second));
  }
  result.description = PartOf(SplitParts(function.description, '\1'), variant);
  result.examples =
    ExamplesOf(function, PartOf(SplitParts(function.example, '\1'), variant));
  for (const auto category : SplitParts(
         PartOf(SplitParts(function.categories, '\1'), variant), ',')) {
    result.categories.emplace_back(category);
  }
  return result;
}

}  // namespace

void RegisterInternalFunctions(BuiltinFunctions& builtins) {
  for (const auto& function : kStaticFunctions) {
    std::visit(
      [&](auto make) {
        auto made = make();
        made.name = function.name;
        auto& definition =
          builtins.AddFunction(std::move(made), function.alias_of);
        auto variants = SplitParts(function.parameters, '\1');
        if (variants.empty()) {
          variants.emplace_back();
        }
        for (size_t i = 0; i < variants.size(); ++i) {
          definition.descriptions.push_back(Describe(function, variants[i], i));
        }
      },
      function.make);
  }
}

}  // namespace duckdb
