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

#include <utility>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs::explain {

struct PostingKey {
  PostingKey(const TermReader& reader, const PostingMeta& meta) noexcept
    : reader{&reader}, meta{meta} {}

  bool operator==(const PostingKey&) const noexcept = default;

  const TermReader* reader;
  PostingMeta meta;
};

template<typename H>
H AbslHashValue(H state, const PostingKey& key) {
  const auto& meta = key.meta;
  return H::combine(std::move(state), key.reader, meta.doc_start, meta.first,
                    meta.last, meta.docs_count, meta.freq);
}

class TermNames {
 public:
  void Add(const TermReader& reader, const PostingMeta& meta,
           const PostingPositions& positions, bytes_view term);

  void AddAll(const TermReader& reader, TermIterator& terms);

  const bstring* Find(const TermReader& reader, const PostingMeta& meta,
                      const PostingPositions& positions) const;

 private:
  struct Name {
    PostingPositions positions;
    bstring term;
  };

  containers::FlatHashMap<PostingKey, std::vector<Name>> _names;
};

}  // namespace irs::explain
