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

#include "iresearch/index/file_names.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>

#include <array>
#include <system_error>

#include "iresearch/formats/index_meta.hpp"
#include "iresearch/formats/norm/segment_reader.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/index/segment/meta.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {
namespace {

struct SegmentFileKind {
  uint8_t kind;
  std::string_view ext;
};

constexpr std::array kSegmentFileKinds{
  SegmentFileKind{kSegFile, kSegExt},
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

}  // namespace

uint64_t SegmentBytes(const SegmentFileSizes& files) noexcept {
  uint64_t bytes = 0;
  for (const auto size : files) {
    bytes += size;
  }
  return bytes;
}

std::vector<std::string> SegmentFileNames(std::string_view segment,
                                          uint8_t kinds) {
  std::vector<std::string> files;
  for (const auto& [kind, ext] : kSegmentFileKinds) {
    if ((kinds & kind) != 0) {
      files.push_back(FileName(segment, ext));
    }
  }
  return files;
}

std::vector<std::string> SegmentFileNames(const SegmentFiles& files) {
  std::vector<std::string> names;
  for (const auto& [kind, ext] : kSegmentFileKinds) {
    if ((files.kinds & kind) != 0) {
      names.push_back(FileName(FileName(files.Id(kind)), ext));
    }
  }
  return names;
}

void AddFileKinds(const SegmentFiles& files, FileKinds& kinds) {
  ForEachSetBit(files.kinds, [&](uint32_t bit) {
    kinds[files.ids[bit]] |= static_cast<uint8_t>(1U << bit);
  });
}

void ChangedFiles::Drop(const SegmentFiles& files) {
  AddFileKinds(files, _dropped);
  _dropped_bytes += SegmentBytes(files.sizes);
}

void ChangedFiles::Add(const SegmentFiles& files) noexcept {
  ForEachSetBit(files.kinds, [&](uint32_t bit) {
    const auto it = _dropped.find(files.ids[bit]);
    if (it != _dropped.end() && (it->second & (1U << bit)) != 0) {
      _dropped_bytes -= files.sizes[bit];
    } else {
      _added_bytes += files.sizes[bit];
    }
  });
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

std::optional<uint8_t> ParseFileKind(std::string_view name) noexcept {
  const auto dot = name.rfind('.');
  if (dot == std::string_view::npos) {
    return std::nullopt;
  }
  name.remove_prefix(dot + 1);
  for (const auto& [kind, ext] : kSegmentFileKinds) {
    if (name == ext) {
      return kind;
    }
  }
  return std::nullopt;
}

}  // namespace irs
