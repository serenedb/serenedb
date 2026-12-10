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

#include <iresearch/common/types/string_type.hpp>
#include <utility>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/string.hpp"

namespace irs::explain {

struct PostingKey {
  PostingKey(const TermReader& reader, const PostingMeta& meta) noexcept;

  bool operator==(const PostingKey&) const noexcept = default;

  const TermReader* reader;
  PostingMeta meta;
};

template<typename H>
H AbslHashValue(H state, const PostingKey& key) {
  const auto& meta = key.meta;
  return H::combine(std::move(state), key.reader, meta.doc_start,
                    meta.doc_delta, meta.pos_start, meta.pos_offset);
}

class TermNames {
 public:
  explicit TermNames(ArenaAllocator& arena) : _arena{arena}, _names{arena} {}

  void Add(const TermReader& reader, const PostingMeta& meta, bytes_view term);

  void AddAll(const TermReader& reader, TermIterator& terms);

  const duckdb::string_t* Find(const TermReader& reader,
                               const PostingMeta& meta) const;

  ArenaAllocator& Arena() noexcept { return _arena; }

 private:
  struct Name {
    duckdb::string_t term;
    bool ambiguous = false;
  };

  ArenaAllocator& _arena;
  ArenaNodeHashMap<PostingKey, Name> _names;
};

}  // namespace irs::explain
