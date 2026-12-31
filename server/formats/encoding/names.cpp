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

#include "server/formats/encoding/names.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <iterator>

#include "server/catalog/types/logical.hpp"

namespace irs::pg {
namespace {

enum : int32_t {
  kSqlAscii,
  kEucJp,
  kEucCn,
  kEucKr,
  kEucTw,
  kEucJis2004,
  kUtf8,
  kMuleInternal,
  kLatin1,
  kLatin2,
  kLatin3,
  kLatin4,
  kLatin5,
  kLatin6,
  kLatin7,
  kLatin8,
  kLatin9,
  kLatin10,
  kWin1256,
  kWin1258,
  kWin866,
  kWin874,
  kKoi8r,
  kWin1251,
  kWin1252,
  kIso88595,
  kIso88596,
  kIso88597,
  kIso88598,
  kWin1250,
  kWin1253,
  kWin1254,
  kWin1255,
  kWin1257,
  kKoi8u,
  kSjis,
  kBig5,
  kGbk,
  kUhc,
  kGb18030,
  kJohab,
  kShiftJis2004,
};

struct Encoding {
  std::string_view name;
  int32_t max_length;
};

constexpr Encoding kEncodings[] = {
  {"SQL_ASCII", 1},  {"EUC_JP", 3},        {"EUC_CN", 3},
  {"EUC_KR", 3},     {"EUC_TW", 4},        {"EUC_JIS_2004", 3},
  {"UTF8", 4},       {"MULE_INTERNAL", 4}, {"LATIN1", 1},
  {"LATIN2", 1},     {"LATIN3", 1},        {"LATIN4", 1},
  {"LATIN5", 1},     {"LATIN6", 1},        {"LATIN7", 1},
  {"LATIN8", 1},     {"LATIN9", 1},        {"LATIN10", 1},
  {"WIN1256", 1},    {"WIN1258", 1},       {"WIN866", 1},
  {"WIN874", 1},     {"KOI8R", 1},         {"WIN1251", 1},
  {"WIN1252", 1},    {"ISO_8859_5", 1},    {"ISO_8859_6", 1},
  {"ISO_8859_7", 1}, {"ISO_8859_8", 1},    {"WIN1250", 1},
  {"WIN1253", 1},    {"WIN1254", 1},       {"WIN1255", 1},
  {"WIN1257", 1},    {"KOI8U", 1},         {"SJIS", 2},
  {"BIG5", 2},       {"GBK", 2},           {"UHC", 2},
  {"GB18030", 4},    {"JOHAB", 3},         {"SHIFT_JIS_2004", 2},
};

static_assert(std::size(kEncodings) == kShiftJis2004 + 1);

struct Alias {
  std::string_view name;
  int32_t encoding;
};

constexpr Alias kAliases[] = {
  {"abc", kWin1258},
  {"alt", kWin866},
  {"big5", kBig5},
  {"euccn", kEucCn},
  {"eucjis2004", kEucJis2004},
  {"eucjp", kEucJp},
  {"euckr", kEucKr},
  {"euctw", kEucTw},
  {"gb18030", kGb18030},
  {"gbk", kGbk},
  {"iso88591", kLatin1},
  {"iso885910", kLatin6},
  {"iso885913", kLatin7},
  {"iso885914", kLatin8},
  {"iso885915", kLatin9},
  {"iso885916", kLatin10},
  {"iso88592", kLatin2},
  {"iso88593", kLatin3},
  {"iso88594", kLatin4},
  {"iso88595", kIso88595},
  {"iso88596", kIso88596},
  {"iso88597", kIso88597},
  {"iso88598", kIso88598},
  {"iso88599", kLatin5},
  {"johab", kJohab},
  {"koi8", kKoi8r},
  {"koi8r", kKoi8r},
  {"koi8u", kKoi8u},
  {"latin1", kLatin1},
  {"latin10", kLatin10},
  {"latin2", kLatin2},
  {"latin3", kLatin3},
  {"latin4", kLatin4},
  {"latin5", kLatin5},
  {"latin6", kLatin6},
  {"latin7", kLatin7},
  {"latin8", kLatin8},
  {"latin9", kLatin9},
  {"mskanji", kSjis},
  {"muleinternal", kMuleInternal},
  {"shiftjis", kSjis},
  {"shiftjis2004", kShiftJis2004},
  {"sjis", kSjis},
  {"sqlascii", kSqlAscii},
  {"tcvn", kWin1258},
  {"tcvn5712", kWin1258},
  {"uhc", kUhc},
  {"unicode", kUtf8},
  {"utf8", kUtf8},
  {"vscii", kWin1258},
  {"win", kWin1251},
  {"win1250", kWin1250},
  {"win1251", kWin1251},
  {"win1252", kWin1252},
  {"win1253", kWin1253},
  {"win1254", kWin1254},
  {"win1255", kWin1255},
  {"win1256", kWin1256},
  {"win1257", kWin1257},
  {"win1258", kWin1258},
  {"win866", kWin866},
  {"win874", kWin874},
  {"win932", kSjis},
  {"win936", kGbk},
  {"win949", kUhc},
  {"win950", kBig5},
  {"windows1250", kWin1250},
  {"windows1251", kWin1251},
  {"windows1252", kWin1252},
  {"windows1253", kWin1253},
  {"windows1254", kWin1254},
  {"windows1255", kWin1255},
  {"windows1256", kWin1256},
  {"windows1257", kWin1257},
  {"windows1258", kWin1258},
  {"windows866", kWin866},
  {"windows874", kWin874},
  {"windows932", kSjis},
  {"windows936", kGbk},
  {"windows949", kUhc},
  {"windows950", kBig5},
};

consteval bool AliasesSorted() {
  for (size_t i = 1; i != std::size(kAliases); ++i) {
    if (!(kAliases[i - 1].name < kAliases[i].name)) {
      return false;
    }
  }
  return true;
}

static_assert(AliasesSorted());

bool Valid(int32_t encoding) noexcept {
  return encoding >= 0 && static_cast<size_t>(encoding) < std::size(kEncodings);
}

}  // namespace

std::string_view EncodingName(int32_t encoding) noexcept {
  return Valid(encoding) ? kEncodings[encoding].name : std::string_view{};
}

int32_t EncodingId(std::string_view name) noexcept {
  name = name.substr(0, name.find('\0'));
  if (name.empty() || name.size() >= irs::pg::kNameDataLen) {
    return -1;
  }
  char buffer[irs::pg::kNameDataLen];
  size_t size = 0;
  for (const char c : name) {
    if (absl::ascii_isalnum(static_cast<unsigned char>(c))) {
      buffer[size++] = absl::ascii_tolower(static_cast<unsigned char>(c));
    }
  }
  const std::string_view key{buffer, size};
  const auto* alias = absl::c_lower_bound(
    kAliases, key,
    [](const Alias& entry, std::string_view key) { return entry.name < key; });
  return alias != std::end(kAliases) && alias->name == key ? alias->encoding
                                                           : -1;
}

std::optional<int32_t> EncodingMaxLength(int32_t encoding) noexcept {
  if (!Valid(encoding)) {
    return std::nullopt;
  }
  return kEncodings[encoding].max_length;
}

}  // namespace irs::pg
