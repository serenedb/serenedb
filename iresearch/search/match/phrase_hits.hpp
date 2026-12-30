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

#include <cstdint>

#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

class PhraseQuery;

}  // namespace irs
namespace irs::detail {

struct PhraseHits {
  TrackedVector<doc_id_t> docs;
  TrackedVector<uint32_t> freqs;
  TrackedVector<score_t> scales;
};

bool ReadsOnce(const PhraseQuery& query, uint64_t interrogations) noexcept;

PhraseHits ReadPhrase(const PhraseQuery& query);

}  // namespace irs::detail
