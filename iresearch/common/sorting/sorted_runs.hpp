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
#include <vector>

#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/utils/ordering/key_plan.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/sorted_merge.hpp"

namespace irs {

class RunArrays {
 public:
  using Source = KeyArrays::Source;

  explicit RunArrays(const uint32_t* order) : _order{order} {}

  template<typename Use>
  void With(const Source& source, Use&& use) const {
    use([words = source.words, order = _order](uint64_t at) {
      return words[order[at]];
    });
  }

  const duckdb::string_t* Text(const Source& source, uint64_t at) const {
    return KeyArrays{}.Text(source, _order[at]);
  }

 private:
  const uint32_t* _order;
};

class SortedRuns {
 public:
  SortedRuns(KeyColumns& keys, size_t rows)
    : _keys{keys}, _order{std::make_unique_for_overwrite<uint32_t[]>(rows)} {}

  SortedRuns(const SortedRuns&) = delete;
  SortedRuns& operator=(const SortedRuns&) = delete;

  size_t Rows() const { return _ends.empty() ? 0 : _ends.back(); }

  void SortRun();
  size_t Merge(std::span<uint32_t> to);

 private:
  using Plan = ordering::KeyPlan<RunArrays>;

  class Source {
   public:
    using Item = ordering::WordRow;
    using Keys = Plan::Keys;
    static constexpr bool kInMemory = false;

    Source(const Plan& plan, std::span<const size_t> ends)
      : _plan{plan}, _ends{ends} {}

    Keys SortKeys() const { return _plan.SortKeys(); }
    size_t Depth() const { return 0; }
    size_t Inputs() const { return _ends.size(); }
    size_t Begin(size_t input) const {
      return input == 0 ? 0 : _ends[input - 1];
    }
    size_t Known(size_t input) const { return _ends[input] - Begin(input); }
    bool Ended(size_t) const { return true; }

    Item At(size_t input, size_t row) const;
    size_t Load(size_t input, size_t kept, size_t begin, size_t count,
                Item* to) const;

    bool Continues(const Item& before, const Item& after) const {
      return after.row == before.row + 1;
    }

   private:
    const Plan& _plan;
    std::span<const size_t> _ends;
  };

  struct Merging {
    Merging(const KeyColumns::Parts& parts, const uint32_t* order,
            std::span<const size_t> ends)
      : plan{RunArrays{order}, parts}, source{plan, ends}, merge{source} {}

    Plan plan;
    Source source;
    ordering::SortedMerge<Source> merge;
    ordering::MergedRows<ordering::WordRow> next;
  };

  KeyColumns& _keys;
  std::unique_ptr<uint32_t[]> _order;
  std::vector<size_t> _ends;
  std::optional<Merging> _merging;
};

}  // namespace irs
