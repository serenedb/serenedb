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

#include "iresearch/search/detail/term_budget.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <span>

namespace irs {
namespace {

inline constexpr double kTermRead = 1;
inline constexpr double kTermMatch = 10;
inline constexpr double kTermSample = 2;
inline constexpr double kRowCheck = 8;
inline constexpr double kFoundRowCheck = 20;

double MatchedShare(const TermReader& reader, bytes_view from, bytes_view to,
                    uint64_t runs, const TermPredicate& accepts,
                    double enough) {
  const auto first = runs;
  uint64_t seen = 0;
  uint64_t matched = 0;
  for (;;) {
    uint64_t taken = 0;
    reader.SampleRuns(from, to, runs, [&](std::span<const bytes_view> run) {
      ++taken;
      seen += run.size();
      matched += absl::c_count_if(
        run, [&](bytes_view term) { return accepts.Accepts(term); });
      return runs == first || matched == 0;
    });
    const auto left = enough - static_cast<double>(seen);
    if (matched != 0 || taken < runs || left <= 0) {
      return static_cast<double>(matched) / static_cast<double>(seen);
    }
    runs = std::min(2 * runs + 1,
                    1 + static_cast<uint64_t>(left / TermReader::kSampledRun));
  }
}

}  // namespace

TermBudget::TermBudget(const PrepareContext& ctx, uint64_t rows) noexcept
  : _rows{static_cast<double>(rows)},
    _rows_to_check{static_cast<double>(std::min(ctx.rows_to_check, rows))},
    _rows_wanted{static_cast<double>(ctx.rows_wanted) +
                 static_cast<double>(ctx.workers - 1)},
    _workers{static_cast<double>(ctx.workers)} {}

void TermBudget::Spend(const TermReader& reader, double read,
                       double matched) noexcept {
  _spent += (kTermRead * read + kTermMatch * matched) * _workers;
  _matched_rows += matched * static_cast<double>(reader.docs_count()) /
                   static_cast<double>(reader.size());
}

void TermBudget::Read(const TermReader& reader, bytes_view from, bytes_view to,
                      const TermPredicate* accepts) {
  constexpr uint64_t kCounted = 1024;
  constexpr uint64_t kTermsPerRun = 256;
  constexpr uint64_t kFirstRuns = 64;
  constexpr double kMaxSampled = 1. / 8;
  const auto terms = reader.CountTerms(from, to);
  const auto read = static_cast<double>(terms);
  if (!accepts) {
    Spend(reader, read, read);
    return;
  }
  if (terms > kCounted) {
    Spend(reader, read, 0);
    const auto runs = std::min(terms / kTermsPerRun, kFirstRuns);
    const auto enough = std::max(
      static_cast<double>(runs * TermReader::kSampledRun),
      std::min(read * kMaxSampled, _spent / (kRowCheck * _rows_wanted)));
    const auto sampling = kTermSample * enough * _workers;
    _spent += sampling;
    if (!Exceeded()) {
      _spent -= sampling;
      Spend(reader, 0,
            read * MatchedShare(reader, from, to, runs, *accepts, enough));
    }
    return;
  }
  const auto it = reader.IteratorUntil(to);
  for (auto more = it->seek_ge(from) != SeekResult::End;
       more && !Exceeded() && (to.empty() || it->value() < to);
       more = it->next()) {
    Spend(reader, 1, accepts->Accepts(it->value()) ? 1 : 0);
  }
}

bool TermBudget::Exceeded() const noexcept {
  const auto share = _matched_rows / _rows;
  const auto rows = share * _rows_to_check > _rows_wanted ? _rows_wanted / share
                                                          : _rows_to_check;
  return _spent > rows * (kRowCheck - kFoundRowCheck * share);
}

}  // namespace irs
