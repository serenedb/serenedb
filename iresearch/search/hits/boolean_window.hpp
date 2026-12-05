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

#include <algorithm>
#include <bit>
#include <cstdint>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/boolean_window_base.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/hits/root.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::hits {

template<typename Lead, typename Optional, typename Excludes>
class BooleanWindow
  : public Root,
    irs::detail::WindowClauses<Lead, utils::Empty, Optional, Excludes> {
  using Clauses =
    irs::detail::WindowClauses<Lead, utils::Empty, Optional, Excludes>;
  using Clauses::_excludes;
  using Clauses::_lead;
  using Clauses::_optional;

 public:
  static constexpr int kSparseWord = 32;
  using Clauses::kExcludes;
  using Clauses::kLead;
  using Clauses::kOptional;
  static constexpr bool kResets =
    kOptional && !irs::detail::LazyReset<Optional>();
  static constexpr bool kTally = kOptional && irs::detail::Tallies<Optional>();
  static_assert(kLead != kOptional);
  static_assert(!kTally || !kExcludes);

  template<typename LeadArgs, typename OptionalArgs, typename ExcludesArgs>
  BooleanWindow(std::piecewise_construct_t, LeadArgs&& lead,
                OptionalArgs&& optional, ExcludesArgs&& excludes,
                score_t constant)
    : Clauses{std::piecewise_construct, std::forward<LeadArgs>(lead),
              std::tuple<>{}, std::forward<OptionalArgs>(optional),
              std::forward<ExcludesArgs>(excludes)},
      _constant{constant} {
    std::fill_n(_window, irs::detail::kWindowDocs, _constant);
  }

  uint32_t Run(doc_id_t begin, doc_id_t end, doc_id_t* IRS_RESTRICT out,
               score_t* IRS_RESTRICT scores) final {
    if (begin > _min) {
      const auto off = static_cast<uint32_t>(begin - _min);
      const auto skip = off / BitsRequired<uint64_t>();
      if (skip >= _words_end) {
        for (; _word != _words_end; ++_word) {
          Drop(_word, _mask[_word], BitsRequired<uint64_t>());
          _mask[_word] = 0;
        }
      } else {
        for (; _word < skip; ++_word) {
          Drop(_word, _mask[_word], BitsRequired<uint64_t>());
          _mask[_word] = 0;
        }
        if (_word == skip) {
          if (const auto bit = off % BitsRequired<uint64_t>(); bit != 0) {
            const auto dropped = _mask[skip] & ((uint64_t{1} << bit) - 1);
            Drop(skip, dropped, static_cast<uint32_t>(bit));
            _mask[skip] ^= dropped;
          }
        }
      }
    }
    if (_next < begin) {
      _next = begin;
    }
    uint32_t n = 0;
    for (;;) {
      const score_t* IRS_RESTRICT const window = _window;
      const auto min = _min;
      const uint32_t avail = end > min ? static_cast<uint32_t>(end - min) : 0;
      const auto limit =
        std::min<uint32_t>(_words_end, avail / BitsRequired<uint64_t>());
      if (_word < limit) {
        const auto from = _word;
        const auto live = LiveWordMask(_mask + from, limit - from);
        if (4 * static_cast<uint32_t>(std::popcount(live)) >=
            3 * (limit - from)) {
          for (; _word != limit; ++_word) {
            if (const auto word = _mask[_word]; word != 0) {
              Emit(out, scores, n, window, min,
                   _word * BitsRequired<uint64_t>(), word);
            }
          }
        } else {
          for (auto held = live; held != 0; held = PopBit(held)) {
            _word = from + static_cast<uint32_t>(std::countr_zero(held));
            Emit(out, scores, n, window, min, _word * BitsRequired<uint64_t>(),
                 _mask[_word]);
          }
          _word = limit;
        }
      }
      if (_word != _words_end) {
        const auto tail = avail % BitsRequired<uint64_t>();
        if (tail == 0) {
          return n;
        }
        const auto base = _word * BitsRequired<uint64_t>();
        auto word = _mask[_word] & ((uint64_t{1} << tail) - 1);
        if (word != 0) {
          _mask[_word] ^= word;
          auto* const counts = [&] {
            if constexpr (kTally) {
              return _optional.Counts() + base;
            } else {
              return static_cast<uint32_t*>(nullptr);
            }
          }();
          ForEachSetBit(word, [&](uint32_t bit) IRS_FORCE_INLINE {
            const auto offset = base + bit;
            bool take = true;
            if constexpr (kTally) {
              take = counts[bit] >= _optional.MinMatch();
              counts[bit] = 0;
            }
            if (take) {
              out[n] = min + static_cast<doc_id_t>(offset);
              scores[n] = _window[offset];
              ++n;
            }
            if constexpr (kTally || kResets) {
              _window[offset] = _constant;
            }
          });
        }
        return n;
      }
      if (_spent) {
        return n;
      }
      if (_next >= end) {
        return n;
      }
      _min = _next;
      const auto max = _min + irs::detail::kWindowDocs;
      doc_id_t next;
      if constexpr (kLead) {
        next = _lead.FillOr(_min, max, _mask);
        if constexpr (kExcludes) {
          _excludes.Remove(_min, max, _mask);
        }
      } else if constexpr (kTally) {
        next = _optional.FillTouched(_min, max, _mask, _window);
      } else {
        next = _optional.Fill(_min, max, _mask, _window);
        if constexpr (kExcludes) {
          _excludes.Remove(_min, max, _mask, _window, _constant);
        }
      }
      _next = next;
      _spent = doc_limits::eof(next);
      _word = 0;
      _words_end = static_cast<uint32_t>(irs::detail::WindowWords(_min, max));
    }
  }

 private:
  IRS_FORCE_INLINE void Drop(uint32_t word, uint64_t bits, uint32_t width) {
    if constexpr (kTally || kResets) {
      if (bits == 0) {
        return;
      }
      const auto base = word * BitsRequired<uint64_t>();
      if (std::popcount(bits) >= irs::detail::kDenseWord) {
        if constexpr (kTally) {
          std::fill_n(_optional.Counts() + base, width, uint32_t{0});
        }
        std::fill_n(_window + base, width, _constant);
        return;
      }
      ForEachSetBit(bits, [&](uint32_t bit) IRS_FORCE_INLINE {
        if constexpr (kTally) {
          _optional.Counts()[base + bit] = 0;
        }
        _window[base + bit] = _constant;
      });
    }
  }

  IRS_FORCE_INLINE void Emit(doc_id_t* IRS_RESTRICT out,
                             score_t* IRS_RESTRICT scores, uint32_t& n,
                             const score_t* IRS_RESTRICT window, doc_id_t min,
                             uint32_t base, uint64_t word) {
    _mask[_word] = 0;
    if constexpr (kTally) {
      auto* const counts = _optional.Counts() + base;
      const auto min_match = _optional.MinMatch();
      if (std::popcount(word) >= irs::detail::kDenseWord) {
        const auto answer = irs::detail::TallyAnswer(counts, min_match);
        std::fill_n(counts, BitsRequired<uint64_t>(), uint32_t{0});
        const auto first = n;
        n = static_cast<uint32_t>(
          MaterializeWord(min + static_cast<doc_id_t>(base), answer, out + n) -
          out);
        const auto full = first + ((n - first) & ~uint32_t{7});
        for (auto i = first; i != full; i += 8) {
          for (uint32_t j = 0; j != 8; ++j) {
            scores[i + j] = window[static_cast<uint32_t>(out[i + j] - min)];
          }
        }
        for (auto i = full; i != n; ++i) {
          scores[i] = window[static_cast<uint32_t>(out[i] - min)];
        }
        std::fill_n(_window + base, BitsRequired<uint64_t>(), _constant);
        return;
      }
      ForEachSetBit(word, [&](uint32_t bit) IRS_FORCE_INLINE {
        const auto offset = base + bit;
        if (counts[bit] >= min_match) {
          out[n] = min + static_cast<doc_id_t>(offset);
          scores[n] = _window[offset];
          ++n;
        }
        counts[bit] = 0;
        _window[offset] = _constant;
      });
      return;
    }
    if (std::popcount(word) < kSparseWord) {
      ForEachSetBit(word, [&](uint32_t bit) IRS_FORCE_INLINE {
        const auto offset = base + bit;
        out[n] = min + static_cast<doc_id_t>(offset);
        scores[n] = _window[offset];
        if constexpr (kResets) {
          _window[offset] = _constant;
        }
        ++n;
      });
      return;
    }
    const auto first = n;
    n = static_cast<uint32_t>(
      MaterializeWord(min + static_cast<doc_id_t>(base), word, out + n) - out);
    const auto full = first + ((n - first) & ~uint32_t{7});
    for (auto i = first; i != full; i += 8) {
      for (uint32_t j = 0; j != 8; ++j) {
        scores[i + j] = window[static_cast<uint32_t>(out[i + j] - min)];
      }
    }
    for (auto i = full; i != n; ++i) {
      scores[i] = window[static_cast<uint32_t>(out[i] - min)];
    }
    if constexpr (kResets) {
      std::fill_n(_window + base, BitsRequired<uint64_t>(), _constant);
    }
  }

  ABSL_CACHELINE_ALIGNED uint64_t _mask[irs::detail::kWindowWords]{};
  ABSL_CACHELINE_ALIGNED score_t _window[irs::detail::kWindowDocs];
  doc_id_t _min = 0;
  doc_id_t _next = doc_limits::kMin;
  uint32_t _word = 0;
  uint32_t _words_end = 0;
  score_t _constant;
  bool _spent = false;
};

}  // namespace irs::hits
