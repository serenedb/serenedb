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

#include <array>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/posting/writer.hpp"

namespace irs::term_dict {

class RangeWriter final {
 public:
  struct Entry {
    bytes_view key;
    PostingMeta meta;
  };

  RangeWriter() = default;
  RangeWriter(const RangeWriter&) = delete;
  RangeWriter& operator=(const RangeWriter&) = delete;

  bool Active() const noexcept { return _pw != nullptr; }
  DocTee Tee() noexcept;
  void Begin(PostingsWriter& pw, uint64_t docs) noexcept;
  void Add(bytes_view term, const PostingMeta& meta);
  void Finish(uint64_t terms);
  // Every level of a part covers all its keys, even with a single range.
  void FinishPart();
  void Append(const RangeWriter& part, uint64_t shift);
  uint64_t Bytes() const noexcept;
  size_t Height() const noexcept { return _height; }
  uint32_t Count(size_t level) const noexcept { return _levels[level].count; }
  Entry At(size_t level, uint32_t i) const noexcept;
  void Clear() noexcept;

 private:
  struct RangePosting {
    bstring key;
    std::vector<doc_id_t> docs;
    PostingMeta meta;
    uint64_t docs_count = 0;
    bool join = false;
  };

  struct Level {
    bstring starts;
    std::vector<PostingMeta> metas;
    RangePosting group;
    RangePosting held;
    uint32_t count = 0;
    uint32_t children = 0;
    bool holding = false;
  };

  struct Child {
    bytes_view key;
    const PostingMeta& meta;
    std::span<const doc_id_t> docs;
    uint64_t docs_count;
  };

  void Push(size_t level, const Child& child);
  void Close(size_t level);
  void Release(size_t level);
  void SortDocs(std::vector<doc_id_t>& docs);

  std::array<Level, kMaxRangeLevels> _levels;
  std::vector<doc_id_t> _sorted;
  PostingsWriter* _pw = nullptr;
  uint64_t _heavy = 0;
  size_t _height = 0;
};

}  // namespace irs::term_dict
