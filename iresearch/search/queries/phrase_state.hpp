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

#pragma once

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

struct TermReader;

struct PostingsState {
  TrackedVector<PostingMeta> metas;
  TrackedVector<PostingPositions> positions;
  const TermReader* reader{};
  detail::PhraseHandles handles;
};

struct NGramState : PostingsState {};

struct PhraseState : PostingsState {
  size_t Slots() const noexcept {
    SDB_ASSERT(!offsets.empty());
    return offsets.size() - 1;
  }

  bool Fixed() const noexcept {
    return metas.size() == Slots() && boosts.empty();
  }

  TrackedVector<score_t> boosts;
  TrackedVector<uint32_t> offsets;
};

static_assert(std::is_nothrow_move_constructible_v<NGramState>);
static_assert(std::is_nothrow_move_assignable_v<NGramState>);
static_assert(std::is_nothrow_move_constructible_v<PhraseState>);
static_assert(std::is_nothrow_move_assignable_v<PhraseState>);

}  // namespace irs
