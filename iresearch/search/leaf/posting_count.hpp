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

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/leaf/posting_leaf.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<typename InputType>
class PostingCount : public PostingLeaf<InputType, kCountShape> {
  using Base = PostingLeaf<InputType, kCountShape>;

  using Base::_doc;
  using Base::_docs;
  using Base::_last;
  using Base::_left_in_leaf;
  using Base::_left_in_list;
  using Base::ReadLeafDelta;

 public:
  PostingCount() = default;

  PostingCount(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool has_score_bounds, bool has_freq) {
    Prepare(meta, doc_in, layout, has_score_bounds, has_freq);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool has_score_bounds, bool has_freq);

  doc_id_t Count(doc_id_t min, doc_id_t max, uint32_t* IRS_RESTRICT counts);
};

template<typename InputType>
void PostingCount<InputType>::Prepare(const PostingMeta& meta,
                                      const duckdb::InputFile* doc_in,
                                      IndexFeatures layout,
                                      bool has_score_bounds, bool has_freq) {
  this->SetFreqLen(has_freq);
  if (!this->OpenList(meta, doc_in, layout, has_score_bounds)) {
    _doc = this->SetInline(meta);
  }
}

template<typename InputType>
doc_id_t PostingCount<InputType>::Count(doc_id_t min, doc_id_t max,
                                        uint32_t* IRS_RESTRICT counts) {
  SDB_ASSERT(min < max);

  if (!this->Start(min, max)) {
    return _doc;
  }

  const auto* const end = std::cend(_docs);
  for (;;) {
    if (_left_in_leaf != 0) {
      const auto* it = ScanNotBelow(end - _left_in_leaf, end, min);
      while (it != end && *it < max) {
        const uint32_t offset = *it - min;
        ++counts[offset];
        ++it;
      }
      _left_in_leaf = end - it;
      if (_left_in_leaf != 0) {
        return _doc = *it;
      }
    }
    if (_left_in_list == 0) {
      return _doc = doc_limits::kEOF;
    }
    ReadLeafDelta(_last);
    if (_last < min) {
      _left_in_leaf = 0;
    }
  }
}

extern template class PostingCount<duckdb::MemoryReader>;
extern template class PostingCount<duckdb::InputFileReader>;

}  // namespace irs::detail
