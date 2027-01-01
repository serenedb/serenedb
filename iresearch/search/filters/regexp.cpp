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

#include "iresearch/search/filters/regexp.hpp"

#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {

QueryBuilder::ptr ByRegexp::PrepareSegment(const SegmentView&,
                                           const PrepareContext&) const {
  THROW_SQL_ERROR(
    ERR_MSG("ByRegexp must be lowered by the optimizer before prepare"));
}

Filter::ptr CreateByRegexp(irs::field_id id, DictRef dict, bytes_view pattern,
                           RegexpSyntax syntax, score_t boost, bool bytes) {
  auto filter =
    FieldTarget{.id = id, .dict = dict, .boost = boost}.Make<ByRegexp>();
  filter->mutable_options()->pattern = pattern;
  filter->mutable_options()->syntax = syntax;
  filter->mutable_options()->bytes = bytes;
  return filter;
}

TermPredicate::ptr ByRegexp::CompileTermPredicate() const {
  return CompilePattern(options());
}

}  // namespace irs
