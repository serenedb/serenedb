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
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/search/detail/multiterm_collector.hpp"
#include "iresearch/search/filters/filter_visitor.hpp"
#include "iresearch/search/queries/multiterm_state.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/noncopyable.hpp"

namespace irs {

template<typename State>
class AllTermsVisitor : public FilterVisitor, util::Noncopyable {
 public:
  AllTermsVisitor(State& state, BlendedTermsCollector* collector,
                  uint32_t thread, const byte_type* stats,
                  bool positions = false) noexcept
    : _state{state},
      _collector{collector},
      _stats{stats},
      _thread{thread},
      _positions{positions} {}

  void Prepare(const SegmentView&, const TermReader& field,
               TermIterator& terms) noexcept final {
    _state.Prepare(&field);

    _terms = &terms;
  }

  bool Visit(score_t boost) final {
    SDB_ASSERT(_terms);
    const auto& meta = _terms->cookie();
    if (_collector) {
      _collector->Collect(_thread, _terms->value(), meta);
    }

    if (_positions) {
      _state.Push(meta, _terms->positions(), boost, _stats);
    } else {
      _state.Push(meta, boost, _stats);
    }
    return true;
  }

 private:
  State& _state;
  BlendedTermsCollector* _collector;
  const byte_type* _stats;
  uint32_t _thread;
  bool _positions;
  TermIterator* _terms{};
};

}  // namespace irs
