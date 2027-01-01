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

#include "server/catalog/compression.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <utility>

#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace sdb::catalog {
namespace {

constexpr std::string_view kDefault = "default";
constexpr std::string_view kCompact = "compact";
constexpr std::string_view kNone = "none";

[[noreturn]] void RefuseOptions(std::string_view text) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid options of a compression method: \"", text, "\""),
    ERR_HINT("Only ", kCompact, " has an option, as in ", kCompact, "(",
             kNsPerBit, " = 2)."));
}

float NsPerBit(std::string_view text) {
  float value;
  if (!absl::SimpleAtof(text, &value) ||
      (value != irs::Compression::kOfStorage &&
       !(value >= irs::Compression::kLeastNs))) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for ", kNsPerBit, ": \"", text, "\""),
      ERR_HINT("Use ", irs::Compression::kOfStorage,
               " to take it from where the files are, or a number from ",
               irs::Compression::kLeastNs, "."));
  }
  return value;
}

}  // namespace

std::string CompressionText(const irs::Compression& compression) {
  using enum irs::CompressionKind;
  switch (compression.kind) {
    case Default:
      return std::string{kDefault};
    case Compact:
      return compression.ns_per_bit == irs::Compression::kOfStorage
               ? std::string{kCompact}
               : absl::StrCat(kCompact, "(", kNsPerBit, " = ",
                              compression.ns_per_bit, ")");
    case None:
      return std::string{kNone};
  }
  SDB_UNREACHABLE();
}

irs::Compression CompressionOf(std::string_view text) {
  const auto at = text.find('(');
  const auto name = absl::StripAsciiWhitespace(text.substr(0, at));
  const bool compact = absl::EqualsIgnoreCase(name, kCompact);
  if (!compact && !absl::EqualsIgnoreCase(name, kDefault)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid compression method \"", name, "\""),
                    ERR_HINT("Use default or compact."));
  }
  auto compression =
    compact ? irs::Compression::Compact : irs::Compression::Default;
  if (at == std::string_view::npos) {
    return compression;
  }
  auto options = absl::StripAsciiWhitespace(text.substr(at + 1));
  const bool closed = absl::ConsumeSuffix(&options, ")");
  const std::pair<std::string_view, std::string_view> option =
    absl::StrSplit(options, absl::MaxSplits('=', 1));
  if (!compact || !closed ||
      !absl::EqualsIgnoreCase(absl::StripAsciiWhitespace(option.first),
                              kNsPerBit)) {
    RefuseOptions(text);
  }
  compression.ns_per_bit = NsPerBit(absl::StripAsciiWhitespace(option.second));
  return compression;
}

}  // namespace sdb::catalog
