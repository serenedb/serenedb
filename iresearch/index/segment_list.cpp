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

#include <bit>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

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

std::vector<ListedSegment> ReadSegmentList(std::string_view text) {
  std::vector<ListedSegment> segments;
  for (const std::string_view line :
       absl::StrSplit(text, '\n', absl::SkipEmpty())) {
    const std::vector<std::string_view> parts = absl::StrSplit(line, ' ');
    uint32_t kinds = 0;
    auto& segment = segments.emplace_back();
    if (parts.size() < 4 ||
        !absl::SimpleAtoi(parts[0], &segment.files.columns) ||
        !absl::SimpleAtoi(parts[1], &segment.files.index) ||
        !absl::SimpleAtoi(parts[2], &kinds) || kinds >= (1U << kFileKinds) ||
        !absl::SimpleAtoi(parts[3], &segment.docs) ||
        parts.size() < 4 + 2 * static_cast<size_t>(std::popcount(kinds)) ||
        (parts.size() - 4 - 2 * static_cast<size_t>(std::popcount(kinds))) %
            3 !=
          0) {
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
    for (; at != parts.size(); at += 3) {
      auto& file = segment.files.attached.emplace_back();
      if (!absl::SimpleAtoi(parts[at], &file.number) ||
          !absl::SimpleAtoi(parts[at + 1], &file.sizes.file) ||
          !absl::SimpleAtoi(parts[at + 2], &file.sizes.footer)) {
        ThrowMalformed(line);
      }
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
  for (const auto& file : files.attached) {
    absl::StrAppend(&out, " ", file.number, " ", file.sizes.file, " ",
                    file.sizes.footer);
  }
  absl::StrAppend(&out, "\n");
}

std::vector<std::shared_ptr<const Segment>> OpenSegmentList(
  const std::shared_ptr<const SegmentDirectory>& directory,
  std::string_view text) {
  std::vector<std::shared_ptr<const Segment>> segments;
  for (const auto& [docs, files] : ReadSegmentList(text)) {
    segments.push_back(std::make_shared<const Segment>(directory, docs, files));
  }
  return segments;
}

}  // namespace irs
