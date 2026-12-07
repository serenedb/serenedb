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

#include "iresearch/index/storage_versions.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

[[noreturn]] void ThrowMalformed(std::string_view line) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                  ERR_MSG("malformed segment list line: ", line));
}

}  // namespace

void AppendSegmentList(std::string& out, const Segment& segment) {
  const auto& files = segment.Files();
  absl::StrAppend(&out, files.id, " ", segment.Docs(), " ",
                  uint32_t{files.kinds});
  for (size_t kind = 0; kind != kFileKinds; ++kind) {
    if ((files.kinds & (1U << kind)) != 0) {
      absl::StrAppend(&out, " ", files.ids[kind], " ", files.sizes[kind]);
    }
  }
  absl::StrAppend(&out, "\n");
}

std::vector<std::shared_ptr<const Segment>> OpenSegmentList(
  const std::shared_ptr<const SegmentDirectory>& directory,
  std::string_view text) {
  std::vector<std::shared_ptr<const Segment>> segments;
  for (const std::string_view line :
       absl::StrSplit(text, '\n', absl::SkipEmpty())) {
    const std::vector<std::string_view> parts = absl::StrSplit(line, ' ');
    SegmentFiles files;
    doc_id_t docs = 0;
    uint32_t kinds = 0;
    if (parts.size() < 3 || !absl::SimpleAtoi(parts[0], &files.id) ||
        !absl::SimpleAtoi(parts[1], &docs) ||
        !absl::SimpleAtoi(parts[2], &kinds) || kinds >= (1U << kFileKinds) ||
        parts.size() != 3 + 2 * static_cast<size_t>(std::popcount(kinds))) {
      ThrowMalformed(line);
    }
    size_t at = 3;
    for (size_t kind = 0; kind != kFileKinds; ++kind) {
      if ((kinds & (1U << kind)) == 0) {
        continue;
      }
      uint64_t id = 0;
      uint64_t size = 0;
      if (!absl::SimpleAtoi(parts[at], &id) ||
          !absl::SimpleAtoi(parts[at + 1], &size)) {
        ThrowMalformed(line);
      }
      files.Add(static_cast<uint8_t>(1U << kind), id, size);
      at += 2;
    }
    segments.push_back(std::make_shared<const Segment>(
      directory, docs, files, BuildVersions().written));
  }
  return segments;
}

}  // namespace irs
