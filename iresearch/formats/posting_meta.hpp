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

#include <cstdint>

#include "iresearch/types.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

struct PostingMeta {
  void clear() noexcept { *this = {}; }

  bool operator==(const PostingMeta&) const noexcept = default;

  uint32_t docs_count = 0;  // How many documents a particular term contains
  uint32_t freq = 0;  // How many times a particular term occur in documents
  uint64_t doc_start = 0;  // where this term's postings start in the .doc file
  doc_id_t doc_delta = 0;
};

struct PostingPositions {
  bool operator==(const PostingPositions&) const noexcept = default;

  uint64_t pos_start = 0;  // where this term's postings start in the .pos file
  uint64_t pay_start = 0;  // where this term's postings start in the .pay file
  uint32_t pos_offset = 0;
};

struct PostingRecord {
  bool operator==(const PostingRecord&) const noexcept = default;

  PostingMeta meta;
  PostingPositions pos;
};

// What a query over a term this segment does not have stands on.
inline constexpr PostingMeta kNoPosting;

}  // namespace irs
