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

#include "iresearch/analysis/tokenizers/wildcard.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/search/filters/wildcard_ngram.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_id.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "server/function/search/ts_common.hpp"

namespace sdb::connector {

template<typename... Pattern>
bool AddNGramPattern(BoolTarget parent, const FilterContext& ctx,
                     const SearchColumnInfo& column_info, bool bytes,
                     Pattern... pattern) {
  auto& tokenizer = *column_info.tokenizer.analyzer;
  if (tokenizer.type() != irs::Type<irs::analysis::WildcardTokenizer>::id()) {
    return false;
  }
  SDB_ASSERT(irs::field_limits::valid(column_info.tokenizer.tokenizer_column));
  auto& filter =
    AddMaybeNegated<irs::ByWildcardNGram>(parent, ctx, column_info);
  filter.SetBoost(ctx.boost);
  filter.SetScorer(&irs::ForceConstScore());
  SetField(filter, column_info);
  auto& options = *filter.mutable_options();
  options = {
    pattern...,
    irs::utils::downCast<irs::analysis::WildcardTokenizer>(tokenizer),
    irs::IsSubsetOf(irs::IndexFeatures::Pos, column_info.tokenizer.features),
    bytes,
  };
  options.store_field_id = column_info.tokenizer.tokenizer_column;
  return true;
}

}  // namespace sdb::connector
