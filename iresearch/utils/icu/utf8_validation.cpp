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

#include "iresearch/utils/icu/utf8_validation.hpp"

#include <absl/strings/match.h>

#include "iresearch/utils/error/binder_exception.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

Utf8Validation ParseUtf8Validation(const std::string& value) {
  if (absl::EqualsIgnoreCase(value, "strict")) {
    return Utf8Validation::STRICT_UTF8;
  }
  if (absl::EqualsIgnoreCase(value, "replace")) {
    return Utf8Validation::REPLACE_UTF8;
  }
  if (absl::EqualsIgnoreCase(value, "ignore")) {
    return Utf8Validation::IGNORE_UTF8;
  }
  throw BinderException(
    "utf8_validation option \"%s\" not recognized, must be one of 'strict', "
    "'replace', 'ignore'",
    value);
}

const ByteSet& NonAsciiBytes() {
  static const ByteSet bytes = [] {
    ByteSet set;
    set.AddRange(static_cast<char>(0x80), static_cast<char>(0xFF));
    return set;
  }();
  return bytes;
}

std::string_view Utf8Replacement(Utf8Validation mode) {
  return mode == Utf8Validation::REPLACE_UTF8 ? "?" : "";
}

template<typename Out>
void RepairUtf8(const char* data, idx_t size, std::string_view replacement,
                Out& out) {
  out.reserve(out.size() + size);
  irs::utf8_utils::ForEachValidRun(
    data, size, [&](const char* run, idx_t length) { out.append(run, length); },
    [&] { out.append(replacement.data(), replacement.size()); });
}

template void RepairUtf8(const char*, idx_t, std::string_view, std::string&);
template void RepairUtf8(const char*, idx_t, std::string_view,
                         irs::TrackedString&);

Utf8Checked RepairInvalidUtf8(Utf8Validation mode, Vector* result,
                              const char* data, idx_t size,
                              string_t& repaired) {
  if (mode == Utf8Validation::STRICT_UTF8) {
    return Utf8Checked::INVALID;
  }
  if (!result) {
    throw InternalException("Repairing invalid UTF-8 requires a target vector");
  }
  repaired = RepairUtf8(mode, *result, data, size);
  return Utf8Checked::REPAIRED;
}

string_t RepairUtf8(Utf8Validation mode, Vector& result, const char* data,
                    idx_t size) {
  D_ASSERT(mode != Utf8Validation::STRICT_UTF8);
  const auto replacement = Utf8Replacement(mode);
  D_ASSERT(replacement.size() <= 1);
  auto target = StringVector::EmptyString(result, size);
  const auto begin = target.GetDataWriteable();
  auto out = begin;
  irs::utf8_utils::ForEachValidRun(
    data, size,
    [&](const char* run, idx_t run_length) {
      memcpy(out, run, run_length);
      out += run_length;
    },
    [&] {
      memcpy(out, replacement.data(), replacement.size());
      out += replacement.size();
    });
  return string_t(begin, UnsafeNumericCast<uint32_t>(out - begin));
}

}  // namespace duckdb
