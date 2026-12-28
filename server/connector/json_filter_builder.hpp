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

#include <absl/status/status.h>

#include <iresearch/common/types/value.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/search/filters/filter.hpp>
#include <span>
#include <string_view>

#include "connector/functions/ts_common.hpp"
#include "connector/search_filter_builder.hpp"

namespace sdb::connector {

bool ReadsJsonPath(const duckdb::Expression& expr);

bool ReadsJsonText(const duckdb::Expression& expr);

bool FoldJsonPath(const ColumnGetter& columns, const duckdb::Expression& expr,
                  SearchColumnInfo& info);

bool FoldJsonValue(const ColumnGetter& columns, const duckdb::Expression& expr,
                   SearchColumnInfo& info);

bool FoldJsonText(const ColumnGetter& columns, const duckdb::Expression& expr,
                  SearchColumnInfo& info);

void SearchEveryPath(SearchColumnInfo& info);

std::string_view JsonPlaceOf(const SearchColumnInfo& info) noexcept;

absl::Status TextNotKept();

bool OnlyStringsStartWith(std::string_view prefix);

absl::Status FromJsonText(BoolTarget filter, const FilterContext& ctx,
                          const SearchColumnInfo& info,
                          std::span<const duckdb::Value* const> values,
                          bool negated);

void AddStringCandidates(BoolTarget filter, const SearchColumnInfo& info,
                         std::string_view prefix, irs::Filter::ptr condition);

bool AddJsonCandidates(BoolTarget filter, const FilterContext& ctx,
                       const duckdb::Expression& expr);

}  // namespace sdb::connector
