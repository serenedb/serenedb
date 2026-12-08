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

#include "iresearch/index/segment_list.hpp"

#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <array>
#include <bit>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {
namespace {

[[noreturn]] void ThrowMalformed(std::string_view line) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                  ERR_MSG("malformed segment list line: ", line));
}

struct ListedSegment {
  doc_id_t docs = 0;
  SegmentFiles files;
};

TrackedVector<ListedSegment> ReadSegmentList(std::string_view text) {
  TrackedVector<ListedSegment> segments{GlobalAccount()};
  for (const std::string_view line :
       absl::StrSplit(text, '\n', absl::SkipEmpty())) {
    std::array<std::string_view, 4 + 2 * kFileKinds> parts;
    size_t count = 0;
    for (const std::string_view part : absl::StrSplit(line, ' ')) {
      if (count == parts.size()) {
        ThrowMalformed(line);
      }
      parts[count++] = part;
    }
    uint32_t kinds = 0;
    auto& segment = segments.emplace_back();
    if (count < 4 || !absl::SimpleAtoi(parts[0], &segment.files.columns) ||
        !absl::SimpleAtoi(parts[1], &segment.files.index) ||
        !absl::SimpleAtoi(parts[2], &kinds) || kinds >= (1U << kFileKinds) ||
        !absl::SimpleAtoi(parts[3], &segment.docs) ||
        count != 4 + 2 * static_cast<size_t>(std::popcount(kinds))) {
      ThrowMalformed(line);
    }
    segment.files.kinds = static_cast<uint8_t>(kinds);
    size_t at = 4;
    for (size_t kind = 0; kind != kFileKinds; ++kind) {
      if ((kinds & (1U << kind)) == 0) {
        continue;
      }
      auto& sizes = segment.files.sizes[kind];
      if (!absl::SimpleAtoi(parts[at], &sizes.file) ||
          !absl::SimpleAtoi(parts[at + 1], &sizes.footer)) {
        ThrowMalformed(line);
      }
      at += 2;
    }
  }
  return segments;
}

}  // namespace

void AppendSegmentList(std::string& out, const Segment& segment) {
  const auto& files = segment.Files();
  absl::StrAppend(&out, files.columns, " ", files.index, " ",
                  static_cast<uint32_t>(files.kinds), " ", segment.Docs());
  for (size_t kind = 0; kind != kFileKinds; ++kind) {
    if ((files.kinds & (1U << kind)) != 0) {
      absl::StrAppend(&out, " ", files.sizes[kind].file, " ",
                      files.sizes[kind].footer);
    }
  }
  absl::StrAppend(&out, "\n");
}

TrackedVector<std::shared_ptr<const Segment>> OpenSegmentList(
  const std::shared_ptr<const SegmentDirectory>& directory,
  std::string_view text) {
  const auto listed = ReadSegmentList(text);
  TrackedVector<std::shared_ptr<const Segment>> segments{GlobalAccount()};
  segments.reserve(listed.size());
  for (const auto& [docs, files] : listed) {
    segments.push_back(MakeTrackedShared<const Segment>(
      GlobalAccount(), directory, docs, files));
  }
  return segments;
}

}  // namespace irs
