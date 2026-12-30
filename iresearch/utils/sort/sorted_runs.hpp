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
#include <memory>
#include <optional>
#include <span>

#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/key_plan.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/sorted_merge.hpp"

namespace irs {

class SortedRuns {
 public:
  SortedRuns(KeyColumns& keys, size_t rows) : _keys{keys}, _order(rows) {}

  SortedRuns(const SortedRuns&) = delete;
  SortedRuns& operator=(const SortedRuns&) = delete;

  size_t Rows() const { return _ends.empty() ? 0 : _ends.back(); }

  void SortRun();
  size_t Merge(std::span<uint32_t> to);

 private:
  using Plan = ordering::KeyPlan<KeyArrays>;

  class Source {
   public:
    using Item = ordering::WordRow;
    using Keys = Plan::Keys;

    Source(const Plan& plan, std::span<const size_t> ends)
      : _plan{plan}, _ends{ends} {}

    Keys SortKeys() const { return _plan.SortKeys(); }
    size_t Inputs() const { return _ends.size(); }
    size_t Begin(size_t input) const {
      return input == 0 ? 0 : _ends[input - 1];
    }
    size_t Known(size_t input) const { return _ends[input] - Begin(input); }

    Item At(size_t input, size_t row) const {
      return SortKeys().ItemOf(Begin(input) + row);
    }
    void Locate(std::span<ordering::InputRows> rows, Item* to) const;
    void LoadLocated(std::span<const ordering::InputRows> rows,
                     Item* items) const;

   private:
    const Plan& _plan;
    std::span<const size_t> _ends;
  };

  struct Merging {
    Merging(const KeyColumns::Parts& parts, std::span<const size_t> ends)
      : plan{KeyArrays{}, parts}, source{plan, ends}, merge{source, buffers} {}

    Plan plan;
    Source source;
    ordering::SortedMerge<Source>::Buffers buffers;
    ordering::SortedMerge<Source> merge;
    ordering::MergedRows<ordering::WordRow> next;
  };

  KeyColumns& _keys;
  irs::ScratchVector<uint32_t> _order;
  TrackedVector<size_t> _ends;
  std::optional<Merging> _merging;
};

}  // namespace irs
