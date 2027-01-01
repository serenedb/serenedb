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

#include <absl/base/optimization.h>

#include <algorithm>
#include <cstdint>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/search/bitset/exclude_block.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/scorers/make_window.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<typename Lead>
inline constexpr bool kBatchLead = requires(Lead& lead, doc_id_t doc) {
  { lead.Batches() } -> std::same_as<bool>;
  lead.Rest(doc);
  lead.Seek(doc);
};

template<typename Lead, typename Others, typename Optional, typename Excludes>
IRS_FORCE_INLINE doc_id_t FillClauses(Lead& lead, Others& others,
                                      Optional& optional, Excludes& excludes,
                                      doc_id_t min, doc_id_t max,
                                      uint64_t* IRS_RESTRICT words) {
  doc_id_t next;
  if constexpr (!std::is_same_v<Lead, utils::Empty>) {
    next = lead.FillOr(min, max, words);
    if constexpr (!std::is_same_v<Others, utils::Empty>) {
      next = std::max(next, others.Restrict(min, max, words));
    }
  } else {
    next = optional.Fill(min, max, words);
  }
  if constexpr (!std::is_same_v<Excludes, utils::Empty>) {
    excludes.Remove(min, max, words);
  }
  return next;
}

template<typename Lead, typename Others, typename Optional, typename Excludes>
class WindowClauses {
 public:
  static constexpr bool kLead = !std::is_same_v<Lead, utils::Empty>;
  static constexpr bool kOthers = !std::is_same_v<Others, utils::Empty>;
  static constexpr bool kOptional = !std::is_same_v<Optional, utils::Empty>;
  static constexpr bool kExcludes = !std::is_same_v<Excludes, utils::Empty>;
  static_assert(kLead || !kOthers);

  template<typename LeadArgs, typename OthersArgs, typename OptionalArgs,
           typename ExcludesArgs>
  WindowClauses(std::piecewise_construct_t, LeadArgs&& lead,
                OthersArgs&& others, OptionalArgs&& optional,
                ExcludesArgs&& excludes)
    : _lead{std::make_from_tuple<Lead>(std::forward<LeadArgs>(lead))},
      _others{std::make_from_tuple<Others>(std::forward<OthersArgs>(others))},
      _optional{
        std::make_from_tuple<Optional>(std::forward<OptionalArgs>(optional))},
      _excludes{
        std::make_from_tuple<Excludes>(std::forward<ExcludesArgs>(excludes))} {}

  WindowClauses(WindowClauses&&) = delete;
  WindowClauses& operator=(WindowClauses&&) = delete;

 protected:
  IRS_FORCE_INLINE doc_id_t FillClauses(doc_id_t min, doc_id_t max,
                                        uint64_t* IRS_RESTRICT words) {
    return detail::FillClauses(_lead, _others, _optional, _excludes, min, max,
                               words);
  }

  IRS_FORCE_INLINE uint32_t KeepBatch(const doc_id_t* in, uint32_t n,
                                      doc_id_t* out) {
    if constexpr (kOthers) {
      n = _others.Keep(in, n, out);
      in = out;
    }
    return DropExcluded(_excludes, in, n, out);
  }

  [[no_unique_address]] Lead _lead;
  [[no_unique_address]] Others _others;
  [[no_unique_address]] Optional _optional;
  [[no_unique_address]] Excludes _excludes;
};

template<typename Derived, typename Score, bool Scored, bool ZeroWindow>
class BooleanWindowBase {
 public:
  explicit BooleanWindowBase(Score score) noexcept : _score{score} {}

  ScoreFunction PrepareScore()
    requires Scored
  {
    return MakeWindowScore(_score.inner, _gathered, _score.absorbed);
  }

  void CollectScorers(std::vector<ScoreFunction>& out)
    requires Scored
  {
    AppendScorer(out, PrepareScore());
  }

 protected:
  doc_id_t From(doc_id_t target) {
    if (doc_limits::eof(target)) {
      return doc_limits::kEOF;
    }
    for (;;) {
      if (!_filled || target >= _min + kWindowDocs) {
        if (_spent) {
          return doc_limits::kEOF;
        }
        Refill(target);
      }
      if (const auto found = FindSet(_mask.data(), target - _min);
          found != kWindowDocs) {
        return _min + found;
      }
      if (_spent) {
        return doc_limits::kEOF;
      }
      if (!NextWindow(_min, _next, target)) {
        return doc_limits::kEOF;
      }
    }
  }

  void Refill(doc_id_t target) {
    SDB_ASSERT(!_filled || target >= _min);
    auto* const words = _mask.data();
    if constexpr (ZeroWindow) {
      ClearScored(words, _window);
    } else {
      Clear(words, kWindowWords);
    }
    _min = WindowStart(target);
    _filled = true;
    _next =
      static_cast<Derived&>(*this).FillWindow(_min, _min + kWindowDocs, words);
    _spent = doc_limits::eof(_next);
  }

  Scratch _mask{};
  [[no_unique_address]] utils::Need<Scored, WindowBuf<score_t>> _window{};
  [[no_unique_address]] utils::Need<Scored, SlackBuf<score_t, kScoreBlock, 0>>
    _gathered{};
  doc_id_t _min = 0;
  doc_id_t _next = doc_limits::kEOF;
  doc_id_t _doc = doc_limits::kInvalid;
  bool _filled = false;
  bool _spent = false;
  [[no_unique_address]] Score _score;
};

}  // namespace irs::detail
