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

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {

struct PostingsBases {
  uint64_t doc = 0;
  uint64_t pos = 0;
  uint64_t pay = 0;
};

struct PostingMeta {
  void clear() noexcept { *this = {}; }

  bool operator==(const PostingMeta&) const noexcept = default;

  uint32_t docs_count = 0;  // How many documents a particular term contains
  uint32_t freq = 0;  // How many times a particular term occur in documents
  doc_id_t first = 0;
  doc_id_t last = 0;
  uint32_t best_freq = 0;
  uint32_t best_norm = 0;
  uint32_t index = 0;
  uint64_t doc_start = 0;  // where this term's postings start in the .doc file
};

enum class PostingShape : uint8_t {
  Single,
  Pair,
  Range,
  Stream,
};

constexpr bool IsRange(uint32_t docs, doc_id_t first, doc_id_t last,
                       uint32_t freq) noexcept {
  return 2 < docs && docs <= doc_limits::kBlockSize &&
         last - first + 1u == docs && (freq == 0 || freq == docs);
}

constexpr PostingShape ShapeOf(const PostingMeta& meta) noexcept {
  if (meta.docs_count <= 2) {
    return meta.docs_count == 2 ? PostingShape::Pair : PostingShape::Single;
  }
  return IsRange(meta.docs_count, meta.first, meta.last, meta.freq)
           ? PostingShape::Range
           : PostingShape::Stream;
}

constexpr bool IsInline(const PostingMeta& meta) noexcept {
  return ShapeOf(meta) != PostingShape::Stream;
}

constexpr uint64_t Holes(const PostingMeta& meta) noexcept {
  const uint32_t span = meta.last - meta.first;
  SDB_ASSERT(span >= meta.docs_count - 1);
  return span - (meta.docs_count - 1);
}

constexpr uint32_t PairFreq(const PostingMeta& meta) noexcept {
  return meta.index;
}

struct InlineSpan {
  static constexpr InlineSpan Of(const PostingMeta& meta) noexcept {
    return {.first = meta.first,
            .last = meta.last,
            .pair = ShapeOf(meta) == PostingShape::Pair};
  }

  constexpr doc_id_t Seek(doc_id_t target) const noexcept {
    if (target <= first) {
      return first;
    }
    if (target > last) {
      return doc_limits::kEOF;
    }
    return pair ? last : target;
  }

  doc_id_t first;
  doc_id_t last;
  bool pair;
};

struct PostingPositions {
  bool operator==(const PostingPositions&) const noexcept = default;

  uint64_t pos_start = 0;  // where this term's postings start in the .pos file
  uint64_t pay_start = 0;  // where this term's postings start in the .pay file
  uint32_t pos_offset = 0;
  uint32_t pos_extent = 0;
  uint32_t pay_extent = 0;
};

struct PostingRecord {
  bool operator==(const PostingRecord&) const noexcept = default;

  PostingMeta meta;
  PostingPositions pos;
};

// What a query over a term this segment does not have stands on.
inline constexpr PostingMeta kNoPosting;

}  // namespace irs
