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

#include <span>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/leaf/posting_leaf.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<typename InputType>
class PostingLead : public PostingLeaf<InputType, kCursorShape> {
  using Base = PostingLeaf<InputType, kCursorShape>;

 public:
  PostingLead() = default;

  PostingLead(const PostingMeta& meta, const duckdb::InputFile* doc_in,
              IndexFeatures layout, bool bounds) {
    Prepare(meta, doc_in, layout, bounds);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool bounds);

  IRS_FORCE_INLINE std::span<const doc_id_t> Leaf() const noexcept {
    return {std::end(this->_docs) - this->_left_in_leaf - 1,
            this->_left_in_leaf + 1};
  }

  uint32_t Ordinal(uint32_t docs_count) const noexcept {
    return docs_count - this->_left_in_list - this->_left_in_leaf - 1;
  }

  IRS_FORCE_INLINE doc_id_t NextLeaf() {
    this->_left_in_leaf = 0;
    return this->Next();
  }
};

template<typename InputType>
void PostingLead<InputType>::Prepare(const PostingMeta& meta,
                                     const duckdb::InputFile* doc_in,
                                     IndexFeatures layout, bool bounds) {
  this->SetFreqLen(FeaturesHaveFreq(layout));
  if (!this->OpenList(meta, doc_in, layout, bounds)) {
    this->SetInline(meta);
  }
}

extern template void
  PostingLeaf<duckdb::MemoryReader, kCursorShape>::ReadLeafDelta(doc_id_t);
extern template bool
  PostingLeaf<duckdb::MemoryReader, kCursorShape>::ReadToDelta(doc_id_t);
extern template void
  PostingLeaf<duckdb::InputFileReader, kCursorShape>::ReadLeafDelta(doc_id_t);
extern template bool
  PostingLeaf<duckdb::InputFileReader, kCursorShape>::ReadToDelta(doc_id_t);
extern template class PostingLead<duckdb::MemoryReader>;
extern template class PostingLead<duckdb::InputFileReader>;

}  // namespace irs::detail
