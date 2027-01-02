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

#include "iresearch/io/files/file_range.hpp"

#include <algorithm>
#include <span>

#include "iresearch/utils/sort/unstable_sort.hpp"

namespace duckdb {

void JoinRanges(std::vector<FileRange>& ranges, idx_t gap) {
  irs::ordering::UnstableSort(
    std::span{ranges},
    [](const FileRange& a, const FileRange& b) { return a.offset < b.offset; });
  size_t joined = 0;
  for (const auto& range : ranges) {
    if (joined != 0) {
      auto& last = ranges[joined - 1];
      if (range.offset <= last.End() || range.offset - last.End() <= gap) {
        last.size = std::max(last.End(), range.End()) - last.offset;
        continue;
      }
    }
    ranges[joined++] = range;
  }
  ranges.resize(joined);
}

}  // namespace duckdb
