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

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"

namespace irs {

class TextRuns {
 public:
  static constexpr size_t kRunBytes = size_t{1} << 19;

  struct Merged {
    std::vector<uint32_t> ids;
    std::vector<std::string_view> texts;
    std::vector<uint32_t> shared;
  };

  size_t Texts() const noexcept { return _texts; }
  size_t Bytes() const noexcept { return _bytes; }

  void Add(std::span<duckdb::string_t> texts, uint32_t first_id);

  void Merge(Merged& merged) const;

  void Clear() noexcept;

 private:
  struct Item {
    uint32_t id;
    uint32_t size;
    uint32_t shared;
  };

  struct Run {
    ScratchVector<char> bytes;
    std::vector<Item> items;
  };

  std::vector<Run> _runs;
  size_t _used = 0;
  size_t _texts = 0;
  size_t _bytes = 0;
  ordering::SortBuffer<ordering::WordRow> _sorting;
};

}  // namespace irs
