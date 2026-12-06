////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>

#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

inline constexpr size_t kPostingNormSlack = 64;

using PostingNorms = std::span<uint32_t, kPostingBlock + kPostingNormSlack>;

struct NormReader : public memory::Managed {
  using ptr = memory::managed_ptr<NormReader>;

  virtual void Get(std::span<const doc_id_t> docs,
                   std::span<uint32_t> values) = 0;

  virtual void GetScoreBlock(std::span<const doc_id_t, kScoreBlock> docs,
                             std::span<uint32_t, kScoreBlock> values) = 0;

  virtual void GetPostingBlock(std::span<const doc_id_t, kPostingBlock> docs,
                               PostingNorms values, doc_id_t next_last,
                               PostingBits bits) = 0;

  virtual uint32_t Get(doc_id_t doc) = 0;

  virtual void Hint(doc_id_t first, doc_id_t last) noexcept = 0;

  virtual score_t GetAvg() const noexcept {
    SDB_ASSERT(false);
    return {};
  }
};

}  // namespace irs
