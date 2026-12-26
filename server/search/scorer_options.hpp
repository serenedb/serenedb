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

#include <iresearch/search/scorers/scorer_options.hpp>
#include <magic_enum/magic_enum.hpp>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "query/config_variable_names.hpp"

namespace duckdb {

class BoundFunctionExpression;
class ClientContext;

}  // namespace duckdb
namespace sdb::search {

std::unique_ptr<irs::Scorer> MakeScorer(const irs::ScorerOptions& spec);

std::optional<irs::ScorerOptions> ExtractScorerFromBound(
  const duckdb::BoundFunctionExpression& func, std::string_view name);

irs::ScorerOptions ParseScorerExpression(
  duckdb::ClientContext* context, std::string_view input,
  std::string_view what = kOptimizeTopKSetting);

using ScorerParameters = std::map<std::string_view, std::string>;

// The checked call of the scorer `name` with the arguments that it takes out of
// `parameters`, nullopt if there is no such scorer.
std::optional<std::string> ScorerCall(std::string_view name,
                                      ScorerParameters& parameters);

}  // namespace sdb::search
namespace magic_enum {

// The SQL spellings of the DFI measures: enum_cast reads these when dfi()'s
// measure argument is parsed, so they are the wire names, not decoration.
template<>
constexpr customize::customize_t
customize::enum_name<irs::ScorerOptions::DfiMeasure>(
  irs::ScorerOptions::DfiMeasure value) noexcept {
  using DfiMeasure = irs::ScorerOptions::DfiMeasure;
  switch (value) {
    case DfiMeasure::Standardized:
      return "standardized";
    case DfiMeasure::Saturated:
      return "saturated";
    case DfiMeasure::ChiSquared:
      return "chi_squared";
  }
  return invalid_tag;
}

}  // namespace magic_enum
