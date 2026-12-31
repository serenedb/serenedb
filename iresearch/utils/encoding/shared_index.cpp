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

#include "iresearch/utils/encoding/shared_index.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <utility>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/row_set.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kLeastUsual = 8;

template<typename F>
decltype(auto) WithCodeWord(unsigned word, F&& f) {
  switch (word) {
    case 0:
      return f.template operator()<uint8_t>();
    case 1:
      return f.template operator()<uint16_t>();
    default:
      return f.template operator()<uint32_t>();
  }
}

template<typename U>
std::vector<uint32_t> Decode(Numbers<U>& numbers) {
  std::vector<uint32_t> values(BlocksOf(numbers.Size()) * kBlockRows);
  U block[kBlockRows];
  for (size_t i = 0; i != BlocksOf(numbers.Size()); ++i) {
    numbers.Read(i, block);
    std::copy_n(block, RowsOf(i, numbers.Size()),
                values.data() + i * kBlockRows);
  }
  values.resize(numbers.Size());
  return values;
}

std::vector<uint32_t> RunNumbersOf(const RowSet& starts) {
  std::vector<uint32_t> runs(starts.Rows());
  uint32_t run = 0;
  size_t row = 0;
  uint16_t listed[kBlockRows + 1];
  for (size_t block = 0; block != BlocksOf(starts.Rows()); ++block) {
    const auto place = starts.Locate(block);
    starts.List(block, place, listed);
    for (size_t i = 0; i != place.count; ++i) {
      const size_t start = block * kBlockRows + listed[i];
      std::fill(runs.begin() + static_cast<ptrdiff_t>(row),
                runs.begin() + static_cast<ptrdiff_t>(start), run);
      row = start;
      ++run;
    }
  }
  std::fill(runs.begin() + static_cast<ptrdiff_t>(row), runs.end(), run);
  return runs;
}

std::vector<uint32_t> RunNumbersOf(const std::vector<uint32_t>& starts,
                                   size_t rows) {
  std::vector<uint32_t> runs(rows);
  for (size_t run = 0; run != starts.size(); ++run) {
    const size_t end = run + 1 != starts.size() ? starts[run + 1] : rows;
    std::fill(runs.begin() + starts[run],
              runs.begin() + static_cast<ptrdiff_t>(end),
              static_cast<uint32_t>(run));
  }
  return runs;
}

class IndexFinder {
 public:
  template<typename U>
  void Find(PartCursor in, size_t rows, const SharedIndex& above) {
    const byte_type head = *in.at++;
    const auto kind = static_cast<NumberKind>(head & 0xF);
    const auto word = static_cast<uint8_t>(head >> 4 & 3);
    const auto place = [&] {
      return static_cast<size_t>(in.at - in.begin);
    };
    const size_t offset = place();
    switch (kind) {
      case NumberKind::Patch: {
        RowSet others;
        in.at = others.Open(in.at, rows);
        OpenNumbers<U>(in, others.Size());
        Find<U>(in, rows, above);
        return;
      }
      case NumberKind::Runs: {
        RowSet starts;
        in.at = starts.Open(in.at, rows);
        const size_t runs = starts.Size() + 1;
        const auto index = Add(above, {.kind = kind, .offset = offset, .size = runs},
                               RunNumbersOf(starts), place());
        Find<U>(in, runs, index);
        return;
      }
      case NumberKind::RunsAt: {
        PackedLine before;
        in.at = before.Open(in.at, BlocksOf(rows) + 1);
        const size_t runs = before[BlocksOf(rows)] + 1;
        const auto starts = OpenNumbers<uint32_t>(in, runs);
        const auto index = Add(above, {.kind = kind, .offset = offset, .size = runs},
                               RunNumbersOf(Decode(*starts), rows), place());
        Find<U>(in, runs, index);
        return;
      }
      case NumberKind::Dictionary: {
        const size_t size = vread<uint64_t>(in.at);
        const size_t codes_at = place();
        WithCodeWord(word, [&]<typename C> {
          const PartCursor codes = in;
          const auto numbers = OpenNumbers<C>(in, rows);
          Add(above, {.kind = kind, .word = word, .offset = codes_at, .size = size}, Decode(*numbers), place());
          Find<C>(codes, rows, above);
        });
        return;
      }
      default:
        return;
    }
  }

  template<typename U>
  void AddValues(PartCursor in, size_t rows) {
    const bool named = absl::c_any_of(_found, [](const SharedIndex& index) {
      return index.levels.size() == 1 &&
             index.levels.front().kind == NumberKind::Dictionary;
    });
    if (named) {
      return;
    }
    const auto offset = static_cast<size_t>(in.at - in.begin);
    const auto numbers = OpenNumbers<U>(in, rows);
    std::vector<U> values(BlocksOf(rows) * kBlockRows);
    for (size_t block = 0; block != BlocksOf(rows); ++block) {
      numbers->Read(block, values.data() + block * kBlockRows);
    }
    values.resize(rows);
    const auto [least, most] = absl::c_minmax_element(values);
    const U base = *least;
    const auto range = static_cast<U>(*most - base);
    if (range >= rows / 2) {
      return;
    }
    std::vector<uint32_t> groups(rows);
    absl::c_transform(values, groups.begin(), [&](U value) {
      return static_cast<uint32_t>(static_cast<U>(value - base));
    });
    Add({},
        {
          .kind = NumberKind::Dictionary,
          .word = static_cast<uint8_t>(std::countr_zero(sizeof(U))),
          .offset = offset,
          .size = static_cast<size_t>(range) + 1,
          .base = base,
        },
        std::move(groups), static_cast<size_t>(in.at - in.begin));
  }

  std::vector<SharedIndex> Take() && { return std::move(_found); }

 private:
  const SharedIndex& Add(const SharedIndex& above, const IndexLevel& level,
                         std::vector<uint32_t> groups, size_t end) {
    SharedIndex index{
      .levels = above.levels,
      .groups = std::move(groups),
      .size = level.size,
      .end = std::max(above.end, end),
    };
    index.levels.push_back(level);
    if (!above.groups.empty()) {
      const auto of = std::exchange(index.groups, above.groups);
      for (auto& group : index.groups) {
        group = of[group];
      }
    }
    return _found.emplace_back(std::move(index));
  }

  std::vector<SharedIndex> _found;
};

}  // namespace

template<typename U>
std::vector<SharedIndex> IndexesOf(PartCursor in, size_t rows) {
  IndexFinder finder;
  finder.Find<U>(in, rows, {});
  finder.AddValues<U>(in, rows);
  return std::move(finder).Take();
}

template<typename U>
bool GroupValues(std::span<const U> values, std::span<const uint8_t> any,
                 const SharedIndex& index, GroupedValues<U>& grouped) {
  const size_t n = values.size();
  const auto there = [&](size_t row) { return any.empty() || any[row] == 0; };
  auto& usual = grouped.usual;
  usual.assign(index.size, 0);
  std::vector<int32_t> votes(index.size);
  const auto* const groups = index.groups.data();
  for (size_t row = 0; row != n; ++row) {
    if (!there(row)) {
      continue;
    }
    const uint32_t group = groups[row];
    auto& vote = votes[group];
    usual[group] = vote == 0 ? values[row] : usual[group];
    vote += vote == 0 || usual[group] == values[row] ? 1 : -1;
  }
  grouped.rows.clear();
  grouped.others.clear();
  std::vector<uint8_t> seen(index.size);
  for (size_t row = 0; row != n; ++row) {
    if (!there(row)) {
      continue;
    }
    const uint32_t group = groups[row];
    seen[group] = 1;
    if (usual[group] != values[row]) {
      grouped.rows.push_back(static_cast<uint32_t>(row));
      grouped.others.push_back(values[row]);
      if (grouped.rows.size() * kLeastUsual > n) {
        return false;
      }
    }
  }
  const auto first = absl::c_find(seen, 1);
  U last = first == seen.end()
             ? U{0}
             : usual[static_cast<size_t>(first - seen.begin())];
  for (size_t group = 0; group != index.size; ++group) {
    last = seen[group] != 0 ? usual[group] : last;
    usual[group] = last;
  }
  return true;
}

#define IRS_SHARED_INDEX_OF(U)                                         \
  template std::vector<SharedIndex> IndexesOf<U>(PartCursor, size_t); \
  template bool GroupValues<U>(std::span<const U>,                    \
                               std::span<const uint8_t>,              \
                               const SharedIndex&, GroupedValues<U>&);

IRS_SHARED_INDEX_OF(uint8_t)
IRS_SHARED_INDEX_OF(uint16_t)
IRS_SHARED_INDEX_OF(uint32_t)
IRS_SHARED_INDEX_OF(uint64_t)

#undef IRS_SHARED_INDEX_OF

}  // namespace irs::encoding
