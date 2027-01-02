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

#include <memory>

#include "iresearch/search/filters/ngram_similarity.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/offsets/root.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/function/search/highlight/token_positions.hpp"

namespace sdb::connector::highlight {

class PositionalMatch {
 public:
  using ptr = std::unique_ptr<PositionalMatch>;

  static ptr Make(const irs::ByPhraseOptions& phrase);
  static ptr Make(const irs::ByNGramSimilarityOptions& ngrams);

  virtual ~PositionalMatch() = default;

  TokenPositions& Part(size_t i) noexcept { return _parts[i]; }

  void Clear() noexcept {
    for (auto& part : _parts) {
      part.Clear();
    }
  }

  virtual void Append(size_t limit,
                      irs::TrackedVector<irs::offsets::Range>& hits) = 0;

 protected:
  explicit PositionalMatch(size_t parts) : _parts{parts} {}

  irs::containers::Fixed<TokenPositions> _parts;
};

}  // namespace sdb::connector::highlight
