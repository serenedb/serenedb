////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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

#include "iresearch/search/scorers/scorer.hpp"

#include "iresearch/formats/posting/score_bound_writer.hpp"
#include "iresearch/search/scorers/options.hpp"

namespace irs {

ScoreBoundWriter::ptr Scorer::PrepareScoreBoundWriter() const {
  switch (BoundType()) {
    case ScoreBoundType::None:
      return nullptr;
    case ScoreBoundType::DivNorm:
      return std::make_unique<FreqNormWriter<kScoreBoundDivNorm>>();
    case ScoreBoundType::MaxFreq:
      return std::make_unique<FreqNormWriter<kScoreBoundMaxFreq>>();
    case ScoreBoundType::MinNorm:
      return std::make_unique<FreqNormWriter<kScoreBoundMinNorm>>();
  }
  std::unreachable();
}

ScoreBoundSource::ptr Scorer::PrepareScoreBoundSource() const {
  switch (BoundType()) {
    case ScoreBoundType::None:
      return nullptr;
    case ScoreBoundType::MaxFreq:
      return std::make_unique<FreqNormSource<kScoreBoundFreq>>();
    case ScoreBoundType::DivNorm:
    case ScoreBoundType::MinNorm:
      return std::make_unique<
        FreqNormSource<kScoreBoundFreq | kScoreBoundNorm>>();
  }
  std::unreachable();
}

bool Scorer::Compatible(const ScorerOptions& persisted) const noexcept {
  const auto type = BoundType();
  return type != ScoreBoundType::None && type == BoundTypeOf(persisted) &&
         (type != ScoreBoundType::MinNorm ||
          !std::holds_alternative<ScorerOptions::Bm25>(persisted.params));
}

}  // namespace irs
