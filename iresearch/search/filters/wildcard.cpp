////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/search/filters/wildcard.hpp"

#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {

QueryBuilder::ptr ByWildcard::PrepareSegment(const SegmentView&,
                                             const PrepareContext&) const {
  THROW_SQL_ERROR(
    ERR_MSG("ByWildcard must be lowered by the optimizer before prepare"));
}

Filter::ptr CreateByWildcard(irs::field_id id, DictRef dict, bytes_view term,
                             score_t boost, bool bytes) {
  auto filter =
    FieldTarget{.id = id, .dict = dict, .boost = boost}.Make<ByWildcard>();
  filter->mutable_options()->term = term;
  filter->mutable_options()->bytes = bytes;
  return filter;
}

TermPredicate::ptr ByWildcard::CompileTermPredicate() const {
  return CompilePattern(options());
}

}  // namespace irs
