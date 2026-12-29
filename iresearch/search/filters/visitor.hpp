////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2020 ArangoDB GmbH, Cologne, Germany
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
/// @author Yuriy Popov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {

class SegmentView;
struct TermReader;

template<typename Terms>
score_t BoostOf(Terms& terms) {
  if constexpr (requires(Terms& t) { t.Boost(); }) {
    return terms.Boost();
  } else {
    return kNoBoost;
  }
}

template<typename Terms, typename Visitor>
void VisitTerms(Terms& terms, Visitor& visitor) {
  do {
    if (!visitor.Visit(BoostOf(terms))) {
      return;
    }
  } while (terms.next());
}

struct FilterVisitor {
  virtual ~FilterVisitor() = default;

  virtual void Prepare(const SegmentView& segment, const TermReader& field,
                       TermIterator& terms) = 0;

  virtual bool Visit(score_t boost) = 0;
};

template<typename Terms, typename Visitor, typename... Args>
void VisitTermsOf(const SegmentView& segment, const TermReader& reader,
                  Visitor& visitor, const Args&... args) {
  Terms terms{reader, args...};
  if (!terms.next()) {
    return;
  }
  visitor.Prepare(segment, reader, terms.GetImpl());
  VisitTerms(terms, visitor);
}

}  // namespace irs
