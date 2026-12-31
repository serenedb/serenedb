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
#include <utility>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/row_set.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kLeastUsual = 8;

template<typename F>
decltype(auto) WithWord(unsigned word, F&& f) {
  switch (word) {
    case 0:
      return f.template operator()<uint8_t>();
    case 1:
      return f.template operator()<uint16_t>();
    case 2:
      return f.template operator()<uint32_t>();
    default:
      return f.template operator()<uint64_t>();
  }
}

template<typename U>
class IndexFinder {
 public:
  static void Find(PartCursor in, size_t rows, const SharedIndex& above,
                   std::vector<SharedIndex>& found) {
    const byte_type head = *in.at++;
    const auto kind = static_cast<NumberKind>(head & 0xF);
    const auto word = static_cast<uint8_t>(head >> 4 & 3);
    IndexLevel level{
      .kind = kind,
      .word = word,
      .offset = static_cast<size_t>(in.at - in.begin),
    };
    switch (kind) {
      case NumberKind::Patch: {
        RowSet others;
        in.at = others.Open(in.at, rows);
        OpenNumbers<U>(in, others.Size());
        Find(in, rows, above, found);
        return;
      }
      case NumberKind::Runs: {
        RowSet starts;
        in.at = starts.Open(in.at, rows);
        level.size = starts.Size() + 1;
        break;
      }
      case NumberKind::RunsAt: {
        PackedLine before;
        in.at = before.Open(in.at, BlocksOf(rows) + 1);
        level.size = before[BlocksOf(rows)] + 1;
        OpenNumbers<uint32_t>(in, level.size);
        break;
      }
      case NumberKind::Dictionary: {
        level.size = vread<uint64_t>(in.at);
        level.offset = static_cast<size_t>(in.at - in.begin);
        WithWord(word, [&]<typename C> { OpenNumbers<C>(in, rows); });
        break;
      }
      default:
        return;
    }
    SharedIndex index{
      .levels = above.levels,
      .size = level.size,
      .end = static_cast<size_t>(in.at - in.begin),
    };
    index.levels.push_back(level);
    found.push_back(index);
    if (kind != NumberKind::Dictionary) {
      Find(in, level.size, index, found);
    }
  }
};

std::vector<uint32_t> RunNumbers(PartCursor in, size_t rows,
                                 const IndexLevel& level) {
  std::vector<uint32_t> runs(rows);
  uint32_t run = 0;
  size_t row = 0;
  const auto start_at = [&](size_t start) {
    std::fill(runs.begin() + static_cast<ptrdiff_t>(row),
              runs.begin() + static_cast<ptrdiff_t>(start), run);
    row = start;
  };
  if (level.kind == NumberKind::Runs) {
    RowSet starts;
    starts.Open(in.at, rows);
    uint16_t listed[kBlockRows + 1];
    for (size_t block = 0; block != BlocksOf(rows); ++block) {
      const auto place = starts.Locate(block);
      starts.List(block, place, listed);
      for (size_t i = 0; i != place.count; ++i) {
        start_at(block * kBlockRows + listed[i]);
        ++run;
      }
    }
  } else {
    PackedLine before;
    in.at = before.Open(in.at, BlocksOf(rows) + 1);
    const auto starts = OpenNumbers<uint32_t>(in, level.size);
    uint32_t listed[kBlockRows];
    for (size_t block = 0; block != BlocksOf(level.size); ++block) {
      starts->Read(block, listed);
      for (size_t i = 0; i != RowsOf(block, level.size); ++i) {
        if (block + i != 0) {
          start_at(listed[i]);
          ++run;
        }
      }
    }
  }
  start_at(rows);
  return runs;
}

std::vector<uint32_t> EntryNumbers(PartCursor in, size_t rows,
                                   const IndexLevel& level) {
  std::vector<uint32_t> entries(rows);
  WithWord(level.word, [&]<typename C> {
    const auto numbers = OpenNumbers<C>(in, rows);
    C read[kBlockRows];
    for (size_t block = 0; block != BlocksOf(rows); ++block) {
      numbers->Read(block, read);
      auto* const to = entries.data() + block * kBlockRows;
      for (size_t i = 0; i != RowsOf(block, rows); ++i) {
        to[i] = static_cast<uint32_t>(read[i] - static_cast<C>(level.base));
      }
    }
  });
  return entries;
}

}  // namespace

template<typename U>
std::vector<SharedIndex> IndexesOf(PartCursor in, size_t rows) {
  std::vector<SharedIndex> found;
  IndexFinder<U>::Find(in, rows, {}, found);
  return found;
}

std::vector<uint32_t> GroupsOf(const byte_type* part, size_t rows,
                               const SharedIndex& index) {
  std::vector<uint32_t> groups;
  for (const auto& level : index.levels) {
    PartCursor in{part};
    in.at += level.offset;
    auto here = level.kind == NumberKind::Dictionary
                  ? EntryNumbers(in, rows, level)
                  : RunNumbers(in, rows, level);
    rows = level.size;
    if (groups.empty()) {
      groups = std::move(here);
      continue;
    }
    for (auto& group : groups) {
      group = here[group];
    }
  }
  return groups;
}

template<typename U>
bool GroupValues(std::span<const U> values, std::span<const uint8_t> any,
                 std::span<const uint32_t> groups, size_t size, Unseen unseen,
                 GroupedValues<U>& grouped) {
  const size_t n = values.size();
  const auto there = [&](size_t row) { return any.empty() || any[row] == 0; };
  auto& usual = grouped.usual;
  usual.assign(size, 0);
  std::vector<int32_t> votes(size);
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
  std::vector<uint8_t> seen(size);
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
  if (unseen == Unseen::Left) {
    size_t kept = 0;
    for (size_t group = 0; group != size; ++group) {
      usual[kept] = usual[group];
      kept += seen[group];
    }
    usual.resize(kept);
    return true;
  }
  const auto first = absl::c_find(seen, 1);
  U last = first == seen.end()
             ? U{0}
             : usual[static_cast<size_t>(first - seen.begin())];
  for (size_t group = 0; group != size; ++group) {
    last = seen[group] != 0 ? usual[group] : last;
    usual[group] = last;
  }
  return true;
}

#define IRS_SHARED_INDEX_OF(U)                                         \
  template std::vector<SharedIndex> IndexesOf<U>(PartCursor, size_t); \
  template bool GroupValues<U>(std::span<const U>,                    \
                               std::span<const uint8_t>,              \
                               std::span<const uint32_t>, size_t,     \
                               Unseen,                                \
                               GroupedValues<U>&);

IRS_SHARED_INDEX_OF(uint8_t)
IRS_SHARED_INDEX_OF(uint16_t)
IRS_SHARED_INDEX_OF(uint32_t)
IRS_SHARED_INDEX_OF(uint64_t)

#undef IRS_SHARED_INDEX_OF

}  // namespace irs::encoding
