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

#include <absl/strings/str_join.h>

#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/wildcard_tokenizer.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/search/filters/regexp_filter.hpp>
#include <iresearch/search/filters/wildcard_ngram_filter.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/string.hpp>

#include "connector/json_filter_builder.hpp"
#include "ts_common.hpp"

namespace magic_enum {

template<>
[[maybe_unused]] constexpr customize::customize_t
customize::enum_name<irs::RegexpSyntax>(irs::RegexpSyntax value) noexcept {
  switch (value) {
    using enum irs::RegexpSyntax;
    case Perl:
      return "perl";
    case PosixEre:
      return "posix";
    default:
      return invalid_tag;
  }
}

}  // namespace magic_enum
namespace sdb::connector {

RegexpArgs ParseRegexpArgs(const duckdb::BoundFunctionExpression& func) {
  static constexpr std::string_view kSyntaxHint =
    "Example: ts_regexp('abc.*') or ts_regexp('foo', 'posix'). "
    "Syntax is 'perl' (default) or 'posix'.";
  SDB_ASSERT(func.GetChildren().size() >= 1 && func.GetChildren().size() <= 2);
  RegexpArgs args;
  GetVarcharArg(*func.GetChildren()[0], args.pattern,
                {"ts_regexp pattern", kSyntaxHint});
  if (func.GetChildren().size() == 2) {
    std::string syntax_name;
    GetVarcharArg(*func.GetChildren()[1], syntax_name,
                  {"ts_regexp syntax", kSyntaxHint});
    auto parsed = magic_enum::enum_cast<irs::RegexpSyntax>(
      syntax_name, magic_enum::case_insensitive);
    if (!parsed) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ts_regexp syntax must be one of [",
                absl::StrJoin(magic_enum::enum_names<irs::RegexpSyntax>(), ", ",
                              [](std::string* out, std::string_view name) {
                                absl::StrAppend(out, "'", name, "'");
                              }),
                "], got '", syntax_name, "'"),
        ERR_HINT(kSyntaxHint));
    }
    args.syntax = *parsed;
  }
  return args;
}

void FromRegexp(BoolTarget parent, const FilterContext& ctx,
                const SearchColumnInfo& column_info,
                const duckdb::BoundFunctionExpression& func) {
  auto [pattern, syntax] = ParseRegexpArgs(func);
  if (column_info.logical_type.id() != duckdb::LogicalTypeId::VARCHAR &&
      column_info.logical_type.id() != duckdb::LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("ts_regexp field is not VARCHAR"));
  }
  const bool bytes = ComparesBytes(column_info, func);
  if (column_info.tokenizer.analyzer->type() ==
      irs::Type<irs::analysis::WildcardTokenizer>::id()) {
    if (!column_info.path.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("ts_regexp is not supported on ", JsonPlaceOf(column_info),
                " with a wildcard dictionary"),
        ERR_HINT("Index the path as an expression, as in "
                 "USING inverted ((doc -> 'key') dict)."));
    }
    auto& rf = AddMaybeNegated<irs::ByWildcardNGram>(parent, ctx, column_info);
    rf.SetBoost(ctx.boost);
    rf.SetScorer(&irs::ForceConstScore());
    SetField(rf, column_info);
    auto* opts = rf.mutable_options();
    *opts = {
      irs::ViewCast<irs::byte_type>(std::string_view{pattern}),
      syntax,
      irs::utils::downCast<irs::analysis::WildcardTokenizer>(
        *column_info.tokenizer.analyzer.get()),
      (column_info.tokenizer.features & irs::IndexFeatures::Pos) ==
        irs::IndexFeatures::Pos,
      bytes,
    };
    SDB_ASSERT(
      irs::field_limits::valid(column_info.tokenizer.tokenizer_column));
    opts->store_field_id = column_info.tokenizer.tokenizer_column;
    return;
  }
  auto regexp = irs::CreateByRegexp(
    FieldOf(column_info), TextOf(column_info),
    irs::ViewCast<irs::byte_type>(std::string_view{pattern}), syntax, ctx.boost,
    bytes);
  if (!ctx.negated) {
    parent.Add(std::move(regexp));
    return;
  }
  AddNegated(parent, column_info, std::move(regexp));
}

}  // namespace sdb::connector
