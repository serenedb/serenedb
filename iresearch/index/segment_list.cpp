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
    auto& segment = segments.emplace_back();
    if (parts.size() < 5 || (parts.size() - 2) % 3 != 0 ||
        !absl::SimpleAtoi(parts[0], &segment.files.id) ||
        !absl::SimpleAtoi(parts[1], &segment.docs)) {
      ThrowMalformed(line);
    }
    for (size_t at = 2; at != parts.size(); at += 3) {
      auto& file = segment.files.files.emplace_back();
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
  absl::StrAppend(&out, files.id, " ", segment.Docs());
  for (const auto& file : files.files) {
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
