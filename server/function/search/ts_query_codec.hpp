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

#include <absl/functional/function_ref.h>

#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

class ClientContext;
class Expression;
class Vector;
struct RecursiveUnifiedVectorFormat;

}  // namespace duckdb
namespace sdb::connector {

inline constexpr duckdb::idx_t kTSQueryTextChild = 0;
inline constexpr duckdb::idx_t kTSQueryTokenizerChild = 1;
inline constexpr duckdb::idx_t kTSQueryBoostChild = 2;
inline constexpr duckdb::idx_t kTSQuerySlopChild = 3;
inline constexpr duckdb::idx_t kTSQueryScorerChild = 4;
inline constexpr duckdb::idx_t kTSQueryMergeChild = 5;
inline constexpr duckdb::idx_t kTSQueryMinMatchChild = 6;

bool TryCastExactInt64(const duckdb::Value& v, duckdb::Value& out);

uint16_t CheckedSlop(int64_t value);

float ClampedBoost(double factor);

enum class TSQueryMerge : uint8_t {
  Default = 0,
  Sum,
  Max,
};

}  // namespace sdb::connector
namespace magic_enum {

template<>
constexpr customize::customize_t
customize::enum_name<sdb::connector::TSQueryMerge>(
  sdb::connector::TSQueryMerge value) noexcept {
  using Merge = sdb::connector::TSQueryMerge;
  switch (value) {
    case Merge::Default:
      return "default";
    case Merge::Sum:
      return "sum";
    case Merge::Max:
      return "max";
  }
  return invalid_tag;
}

}  // namespace magic_enum
namespace sdb::connector {

template<typename Str>
struct TSQueryFields {
  Str text;
  Str tokenizer;
  Str scorer;
  uint16_t slop = 0;
  float boost = 1.0f;
  TSQueryMerge merge = TSQueryMerge::Default;
  uint32_t min_match = 0;
};

using TSQueryParts = TSQueryFields<std::string>;
using TSQueryRowView = TSQueryFields<std::string_view>;

template<typename Parts, typename Visit>
void VisitTSQueryChildren(Parts& parts, Visit&& visit) {
  visit(kTSQueryTextChild, parts.text);
  visit(kTSQueryTokenizerChild, parts.tokenizer);
  visit(kTSQueryBoostChild, parts.boost);
  visit(kTSQuerySlopChild, parts.slop);
  visit(kTSQueryScorerChild, parts.scorer);
  visit(kTSQueryMergeChild, parts.merge);
  visit(kTSQueryMinMatchChild, parts.min_match);
}

template<typename T>
using TSQueryStored =
  std::conditional_t<std::is_enum_v<T>, std::underlying_type<T>,
                     std::type_identity<T>>::type;

template<typename Str>
bool HasModifiers(const TSQueryFields<Str>& parts) {
  return !parts.tokenizer.empty() || parts.boost != 1.0f || parts.slop != 0 ||
         !parts.scorer.empty() || parts.merge != TSQueryMerge::Default ||
         parts.min_match != 0;
}

std::optional<TSQueryRowView> TryGetTSQueryParts(const duckdb::Value& value
                                                 [[clang::lifetimebound]]);

TSQueryParts TSQueryPartsForType(const duckdb::LogicalType& type,
                                 std::string_view text);

void WriteTSQueryRow(duckdb::Vector& result, duckdb::idx_t row,
                     const TSQueryParts& parts);

duckdb::Value MakeTSQueryValue(const duckdb::LogicalType& type,
                               std::string_view text);

using TSQueryTextWrite = absl::FunctionRef<void(std::string_view)>;

void WriteTSQueryValueText(const TSQueryRowView& parts, TSQueryTextWrite write);

TSQueryRowView ReadTSQueryRow(const duckdb::RecursiveUnifiedVectorFormat& value,
                              duckdb::idx_t row);

void WriteTSQueryRowText(const duckdb::RecursiveUnifiedVectorFormat& value,
                         duckdb::idx_t row, TSQueryTextWrite write);

std::string_view RenderTSQueryValueText(const TSQueryRowView& parts,
                                        std::string& scratch);

std::optional<duckdb::Value> TryFoldTSQueryCall(
  duckdb::ClientContext& context, const duckdb::BoundFunctionExpression& call);

void FoldStructuredConstants(duckdb::ClientContext& context,
                             std::unique_ptr<duckdb::Expression>& expr);

std::unique_ptr<duckdb::Expression> TryParseStructuredTSQueryText(
  std::string_view text, duckdb::ClientContext& context);

}  // namespace sdb::connector
