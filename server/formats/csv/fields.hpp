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

#pragma once

#include <simdutf.h>

#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "server/formats/copy/from.hpp"

namespace duckdb {

enum class CopyFieldKind : uint8_t {
  VALUE,
  NULL_VALUE,
  DEFAULT_VALUE,
};

std::string_view UnescapePostgresText(std::string_view field, char* out,
                                      bool& escaped_high_or_nul);

std::string_view UnquotePostgresCsv(std::string_view field, char quote,
                                    char escape, char* out);

std::string CopyInvalidUtf8(std::string_view bytes);

template<typename ALLOCATE>
CopyFieldKind ReadCopyFieldInto(const CopyFromRules& rules, idx_t column,
                                std::string_view raw, ALLOCATE&& out,
                                std::string_view& value) {
  auto& options = rules.options;
  if (rules.Text()) {
    if (raw == options.null_str) {
      return CopyFieldKind::NULL_VALUE;
    }
    if (options.IsDefault(raw)) {
      return CopyFieldKind::DEFAULT_VALUE;
    }
    value = raw;
    if (raw.find('\\') != std::string_view::npos) {
      bool escaped_high_or_nul;
      value = UnescapePostgresText(raw, out(raw.size()), escaped_high_or_nul);
      if (escaped_high_or_nul &&
          !simdutf::validate_utf8_text(value.data(), value.size())) {
        ThrowCopyError(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE,
                       CopyInvalidUtf8(value));
      }
    }
    return CopyFieldKind::VALUE;
  }
  if (raw.find(options.quote) == std::string_view::npos) {
    const bool force_not_null =
      !rules.force_not_null.empty() && rules.force_not_null[column];
    if (!force_not_null && raw == options.null_str) {
      return CopyFieldKind::NULL_VALUE;
    }
    if (options.IsDefault(raw)) {
      return CopyFieldKind::DEFAULT_VALUE;
    }
    value = raw;
    return CopyFieldKind::VALUE;
  }
  value =
    UnquotePostgresCsv(raw, options.quote, options.escape, out(raw.size()));
  if (!rules.force_null.empty() && rules.force_null[column] &&
      value == options.null_str) {
    return CopyFieldKind::NULL_VALUE;
  }
  return CopyFieldKind::VALUE;
}

inline CopyFieldKind ReadCopyField(const CopyFromRules& rules, idx_t column,
                                   std::string_view raw, char* out,
                                   std::string_view& value) {
  return ReadCopyFieldInto(
    rules, column, raw, [out](idx_t) { return out; }, value);
}

struct CopyEndScan {
  std::string_view carry;
  std::string_view data;
};

class CopyEndMarkerScanner {
 public:
  CopyEndScan Scan(std::string_view chunk);
  std::string_view Finish();
  bool Ended() const { return ended; }

 private:
  std::string_view Hold(std::string_view chunk, idx_t at);
  std::string_view ScanChunk(std::string_view chunk);
  template<char LINE_BREAK>
  std::string_view ScanBlocks(std::string_view chunk);
  bool StopsAtMarker(std::string_view chunk, idx_t offset, uint64_t candidates,
                     std::string_view& result);
  void LearnLineBreak(const char* data, idx_t at, idx_t size);

 private:
  std::string pending;
  std::string carry;
  uint64_t escape_carry = 0;
  bool at_line_start = true;
  bool ended = false;
  char line_break = '\0';
  bool crlf = false;
  bool cr_pending = false;
};

std::string CopyPrintout(std::string_view value);

std::string CopyContext(std::string_view source, idx_t line,
                        std::string_view column, bool has_value,
                        std::string_view value);
std::string CopyContext(std::string_view source, std::string_view position,
                        std::string_view column, bool has_value,
                        std::string_view value);

}  // namespace duckdb
