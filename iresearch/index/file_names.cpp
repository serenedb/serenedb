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

#include <system_error>

namespace irs {

uint64_t SegmentBytes(const SegmentFiles& files) noexcept {
  uint64_t bytes = 0;
  for (const auto& file : files.files) {
    bytes += file.sizes.file;
  }
  return bytes;
}

uint64_t DeadBytes(const SegmentFiles& files) noexcept {
  uint64_t bytes = 0;
  for (const auto& file : files.files) {
    bytes += file.dead;
  }
  return bytes;
}

std::vector<std::string> SegmentFileNames(const SegmentFiles& files) {
  std::vector<std::string> names;
  names.reserve(files.files.size());
  for (const auto& file : files.files) {
    names.push_back(FileName(files.id, file.number));
  }
  return names;
}

std::string FileName(uint64_t id) { return absl::StrFormat("%016x", id); }

std::string FileName(uint64_t id, uint64_t number) {
  return absl::StrFormat("%016x.%u", id, number);
}

std::string FileName(std::string_view name, std::string_view ext) {
  return absl::StrCat(name, ".", ext);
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

bool ParseSegmentFile(std::string_view name, uint64_t& id,
                      uint64_t& number) noexcept {
  constexpr size_t kDigits = 16;
  if (name.size() < kDigits + 2 || name[kDigits] != '.' ||
      !ParseSegmentId(name, id)) {
    return false;
  }
  const auto digits = name.substr(kDigits + 1);
  if (digits.size() > 1 && digits.front() == '0') {
    return false;
  }
  const auto [ptr, ec] = fast_float::from_chars(
    digits.data(), digits.data() + digits.size(), number, 10);
  return ec == std::errc{} && ptr == digits.data() + digits.size();
}

}  // namespace irs
