////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include "file_names.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>

#include <array>
#include <string_view>
#include <system_error>
#include <utility>

#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/index/idx_footer.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

struct SegmentFileKind {
  uint8_t kind;
  std::string_view ext;
};

constexpr std::array kSegmentFileKinds{
  SegmentFileKind{kColFile, kFormatExt},
  SegmentFileKind{kIdxFile, kIdxFormatExt},
  SegmentFileKind{kDocFile, PostingsWriter::kDocExt},
  SegmentFileKind{kPosFile, PostingsWriter::kPosExt},
  SegmentFileKind{kPayFile, PostingsWriter::kPayExt},
  SegmentFileKind{kNrmFile, kNormExt},
};

static_assert([] {
  for (size_t i = 0; i != kSegmentFileKinds.size(); ++i) {
    if (KindIndex(kSegmentFileKinds[i].kind) != i) {
      return false;
    }
  }
  return kSegmentFileKinds.size() == kFileKinds;
}());

void PushFileName(containers::TrackedStrings& names, std::string_view name,
                  std::string_view ext) {
  containers::OwnedString file{names.get_allocator()};
  file.Append(name);
  file.push_back('.');
  file.Append(ext);
  names.push_back(std::move(file));
}

}  // namespace

uint64_t SegmentBytes(const SegmentFileSizes& files) noexcept {
  uint64_t bytes = 0;
  for (const auto& file : files) {
    bytes += file.file;
  }
  return bytes;
}

void AppendSegmentFileNames(containers::TrackedStrings& names,
                            std::string_view segment, uint8_t kinds) {
  for (const auto& [kind, ext] : kSegmentFileKinds) {
    if ((kinds & kind) != 0) {
      PushFileName(names, segment, ext);
    }
  }
}

containers::TrackedStrings SegmentFileNames(std::string_view segment,
                                            uint8_t kinds,
                                            TrackedAllocator<> alloc) {
  containers::TrackedStrings files{alloc};
  AppendSegmentFileNames(files, segment, kinds);
  return files;
}

containers::TrackedStrings SegmentFileNames(const SegmentFiles& files,
                                            TrackedAllocator<> alloc) {
  const auto columns = FileName(files.columns);
  const auto index = FileName(files.index);
  containers::TrackedStrings names{alloc};
  for (const auto& [kind, ext] : kSegmentFileKinds) {
    if ((files.kinds & kind) != 0) {
      PushFileName(names, (kind & kColumnFiles) != 0 ? columns : index, ext);
    }
  }
  return names;
}

std::string FileName(uint64_t id) { return absl::StrFormat("%016x", id); }

std::string FileName(std::string_view name, std::string_view ext) {
  return absl::StrCat(name, ".", ext);
}

std::string FileName(std::string_view name, uint8_t kind) {
  return FileName(name, kSegmentFileKinds[KindIndex(kind)].ext);
}

bool ParseSegmentId(std::string_view name, uint64_t& id) noexcept {
  constexpr size_t kDigits = 16;
  if (name.size() < kDigits ||
      (name.size() != kDigits && name[kDigits] != '.')) {
    return false;
  }
  const auto* begin = name.data();
  const auto* end = begin + kDigits;
  const auto [ptr, ec] = fast_float::from_chars(begin, end, id, 16);
  return ec == std::errc{} && ptr == end;
}

}  // namespace irs
