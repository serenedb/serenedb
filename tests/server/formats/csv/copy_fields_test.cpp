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

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/copy/from.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/csv/fields.hpp"
#include "server/formats/csv/reader/option.hpp"
#include "server/formats/encoding/decode.hpp"
#include "server/formats/encoding/encode.hpp"
#include "server/formats/rows/input.hpp"
#include "server/formats/rows/lexer.hpp"
#include "server/formats/rows/ranges.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::CopyFieldKind;
using duckdb::CopyFormat;
using duckdb::CopyFormatOptions;
using duckdb::CopyFromRules;
using duckdb::idx_t;
using duckdb::ReadCopyField;
using duckdb::RowDialect;
using duckdb::TextEncoding;
using duckdb::UnescapePostgresText;

struct Lexed {
  std::vector<std::vector<std::string_view>> rows;
  bool unfinished = false;
};

Lexed Lex(const RowDialect& dialect, idx_t columns, std::string_view input,
          idx_t max_rows) {
  duckdb::RowLexer lexer{dialect, columns, std::numeric_limits<idx_t>::max(),
                         true,    false,   true};
  duckdb::MemoryRowSource source{nullptr, input.data(), input.size()};
  duckdb::RowRanges ranges{
    duckdb::Allocator::DefaultAllocator(), lexer, source, 0, input.size(),
    duckdb::DConstants::INVALID_INDEX,     true};
  duckdb::RowRangeReader reader{ranges};
  reader.Start(0, true, false, false);
  Lexed result;
  while (reader.Advance(max_rows) != duckdb::RowReadResult::DONE) {
    const auto count = std::min(reader.Ready(), max_rows);
    const auto& fields = reader.fields;
    const auto& window = *reader.window.bytes;
    const auto shift = reader.cursor.anchor - window.offset;
    for (idx_t row = 0; row < count; ++row) {
      const auto* anomaly =
        fields.HasAnomalies() ? fields.Anomaly(row) : nullptr;
      const auto field_count = anomaly ? anomaly->fields : columns;
      auto& row_fields = result.rows.emplace_back();
      row_fields.reserve(field_count);
      auto begin = fields.rows[row] + shift;
      for (idx_t column = 0; column < field_count; ++column) {
        const auto end_bits =
          column < columns ? fields.ends[row * columns + column]
                           : fields.extras[anomaly->extras + column - columns];
        const auto end = (end_bits & duckdb::ROW_FIELD_MASK) + shift;
        row_fields.emplace_back(window.data + begin, end - begin);
        begin = end + dialect.delimiter_size;
      }
    }
    result.unfinished = reader.cursor.unfinished;
    reader.Emit(count);
  }
  return result;
}

struct PostgresCsvField {
  std::string value;
  bool quoted = false;
};

struct PostgresCsvReference {
  std::vector<std::vector<PostgresCsvField>> rows;
  bool unterminated = false;
};

// Keep record boundaries independent of field unquoting, as in PostgreSQL COPY.
PostgresCsvReference ParseCsv(std::string_view input,
                              std::string_view delimiter, char quote,
                              char escape) {
  PostgresCsvReference result;
  const char quoted_escape = escape == quote ? '\0' : escape;
  size_t start = 0;
  bool in_quote = false;
  bool last_was_escape = false;
  const auto line = [&](size_t end, bool at_eof) {
    auto text = input.substr(start, end - start);
    if (!text.empty() && text.back() == '\r' && !(at_eof && in_quote)) {
      text.remove_suffix(1);
    }
    auto& fields = result.rows.emplace_back(1);
    bool quoted = false;
    for (size_t i = 0; i < text.size();) {
      const char c = text[i++];
      if (quoted && c == escape && i < text.size() &&
          (text[i] == escape || text[i] == quote)) {
        fields.back().value.push_back(text[i++]);
      } else if (c == quote) {
        quoted = !quoted;
        fields.back().quoted = true;
      } else if (!quoted && text.substr(i - 1).starts_with(delimiter)) {
        fields.emplace_back();
        i += delimiter.size() - 1;
      } else {
        fields.back().value.push_back(c);
      }
    }
    result.unterminated |= quoted;
  };
  for (size_t i = 0; i < input.size(); ++i) {
    const char c = input[i];
    if (in_quote && c == quoted_escape) {
      last_was_escape = !last_was_escape;
    }
    if (c == quote && !last_was_escape) {
      in_quote = !in_quote;
    }
    if (c != quoted_escape) {
      last_was_escape = false;
    }
    if (!in_quote && c == '\n') {
      line(i, false);
      start = i + 1;
    }
  }
  if (start < input.size()) {
    line(input.size(), true);
  }
  result.unterminated |= in_quote;
  return result;
}

std::vector<std::string_view> TextLines(std::string_view input) {
  std::vector<std::string_view> lines;
  const auto line = [&](std::string_view text) {
    size_t before_cr = 0;
    for (size_t j = text.size(); j > 1 && text[j - 2] == '\\'; --j) {
      ++before_cr;
    }
    if (!text.empty() && text.back() == '\r' && before_cr % 2 == 0) {
      text.remove_suffix(1);
    }
    lines.push_back(text);
  };
  size_t start = 0;
  size_t backslashes = 0;
  for (size_t i = 0; i < input.size(); ++i) {
    if (input[i] == '\\') {
      ++backslashes;
      continue;
    }
    if (input[i] == '\n' && backslashes % 2 == 0) {
      line(input.substr(start, i - start));
      start = i + 1;
    }
    backslashes = 0;
  }
  if (backslashes % 2 != 0) {
    lines.push_back(input.substr(start, input.size() - start - 1));
  } else if (start < input.size()) {
    line(input.substr(start));
  }
  return lines;
}

std::vector<std::string_view> SplitTextLine(std::string_view line,
                                            char delimiter) {
  std::vector<std::string_view> fields;
  size_t start = 0;
  for (size_t i = 0; i < line.size(); ++i) {
    if (line[i] == '\\') {
      ++i;
    } else if (line[i] == delimiter) {
      fields.push_back(line.substr(start, i - start));
      start = i + 1;
    }
  }
  fields.push_back(line.substr(start));
  return fields;
}

void RandomInput(std::mt19937_64& rng, size_t limit, std::string_view alphabet,
                 std::string& input) {
  input.resize_and_overwrite(rng() % limit, [&](char* out, size_t size) {
    for (size_t i = 0; i < size; ++i) {
      out[i] = alphabet[rng() % alphabet.size()];
    }
    return size;
  });
}

TEST(CopyFieldsTest, CsvFieldsMatchPostgres) {
  constexpr std::string_view kDelimiters[] = {",",   ",",    ",",   "||",
                                              "aab", "<,;>", "abab"};
  std::mt19937_64 rng{17};
  std::string input;
  input.reserve(170);
  char out[170];
  CopyFromRules rules;
  rules.options.format = CopyFormat::CSV;
  rules.options.quote = '"';
  rules.options.null_str = "\x01";
  for (size_t iter = 0; iter < 200'000; ++iter) {
    const char escape = iter % 4 == 3 ? '\\' : '"';
    const auto columns = 1 + rng() % 3;
    const auto delimiter = kDelimiters[rng() % std::size(kDelimiters)];
    input.clear();
    for (const auto size = rng() % 160; input.size() < size;) {
      constexpr std::string_view kAlphabet = "a\"\n\r\\b ";
      const auto at = rng() % (kAlphabet.size() + 2);
      if (at < kAlphabet.size()) {
        input += kAlphabet[at];
      } else {
        input += delimiter.substr(0, delimiter.size() - rng() % 2);
      }
    }
    SCOPED_TRACE(absl::StrCat("iteration ", iter, ", columns ", columns,
                              ", delimiter ", delimiter, ", input ",
                              absl::CEscape(input)));
    const auto expected = ParseCsv(input, delimiter, '"', escape);
    const auto lexed = Lex(RowDialect::PostgresCsv(delimiter, '"', escape),
                           columns, input, 1 + rng() % 6);
    ASSERT_EQ(lexed.unfinished, expected.unterminated);
    if (expected.unterminated) {
      continue;
    }
    ASSERT_EQ(lexed.rows.size(), expected.rows.size());
    rules.options.escape = escape;
    for (size_t row = 0; row < lexed.rows.size(); ++row) {
      const auto& fields = lexed.rows[row];
      const auto& reference = expected.rows[row];
      ASSERT_EQ(fields.size(), reference.size());
      const auto count = std::min<size_t>(fields.size(), columns);
      for (size_t column = 0; column < count; ++column) {
        std::string_view value;
        ASSERT_EQ(ReadCopyField(rules, column, fields[column], out, value),
                  CopyFieldKind::VALUE);
        ASSERT_EQ(fields[column].contains('"'), reference[column].quoted);
        ASSERT_EQ(value, reference[column].value);
      }
    }
  }
}

TEST(CopyFieldsTest, TextLinesAndDelimitersMatchPostgres) {
  std::mt19937_64 rng{7};
  std::string input;
  input.reserve(160);
  for (size_t iter = 0; iter < 100'000; ++iter) {
    const auto columns = 1 + rng() % 3;
    RandomInput(rng, 160, "a\t\n\\\r.Nb", input);
    SCOPED_TRACE(absl::StrCat("iteration ", iter, ", columns ", columns,
                              ", input ", absl::CEscape(input)));
    const auto lines = TextLines(input);
    const auto lexed =
      Lex(RowDialect::PostgresText('\t'), columns, input, 1 + rng() % 8);
    ASSERT_EQ(lexed.rows.size(), lines.size());
    for (size_t row = 0; row < lines.size(); ++row) {
      ASSERT_EQ(lexed.rows[row], SplitTextLine(lines[row], '\t')) << row;
    }
  }
}

TEST(CopyFieldsTest, UnescapesPostgresText) {
  char out[64];
  bool escaped_high_or_nul = false;
  ASSERT_EQ(UnescapePostgresText("a\\tb\\nc\\\\d", out, escaped_high_or_nul),
            "a\tb\nc\\d");
  ASSERT_FALSE(escaped_high_or_nul);
  ASSERT_EQ(
    UnescapePostgresText("\\x41\\101\\x\\q\\", out, escaped_high_or_nul),
    "AAxq\\");
  ASSERT_FALSE(escaped_high_or_nul);
  ASSERT_EQ(UnescapePostgresText("\\777", out, escaped_high_or_nul), "\xFF");
  ASSERT_TRUE(escaped_high_or_nul);
  ASSERT_EQ(UnescapePostgresText("a\\0b", out, escaped_high_or_nul),
            std::string_view("a\0b", 3));
  ASSERT_TRUE(escaped_high_or_nul);
  ASSERT_EQ(UnescapePostgresText("\\x00", out, escaped_high_or_nul),
            std::string_view("\0", 1));
  ASSERT_TRUE(escaped_high_or_nul);
  ASSERT_ANY_THROW(UnescapePostgresText("a\\.b", out, escaped_high_or_nul));
}

char FirstLineBreak(const CopyFormatOptions& options,
                    std::span<const std::string_view> pieces) {
  duckdb::RowLineBreakSearch search{RowDialect::Postgres(options), false};
  size_t total = 0;
  for (const auto piece : pieces) {
    total += piece.size();
  }
  std::string head;
  head.reserve(total);
  for (const auto piece : pieces) {
    head.append(piece);
    if (search.Feed(head.data(), head.size(), head.size() == total)) {
      break;
    }
  }
  return search.Kind() == duckdb::NewLineIdentifier::SINGLE_R ? '\r' : '\n';
}

TEST(CopyFieldsTest, FirstLineBreakAtEverySplit) {
  struct Case {
    CopyFormat format;
    std::string_view input;
    char expected;
  };
  constexpr Case kCases[] = {
    {.format = CopyFormat::TEXT, .input = "a\tb\nc", .expected = '\n'},
    {.format = CopyFormat::TEXT, .input = "a\tb\r\nc", .expected = '\n'},
    {.format = CopyFormat::TEXT, .input = "a\tb\rc", .expected = '\r'},
    {.format = CopyFormat::TEXT, .input = "a\\\nb\rc\n", .expected = '\r'},
    {.format = CopyFormat::TEXT, .input = "a\\\rb\r\n", .expected = '\n'},
    {.format = CopyFormat::TEXT, .input = "ab\r", .expected = '\r'},
    {.format = CopyFormat::TEXT, .input = "ab\\", .expected = '\n'},
    {.format = CopyFormat::TEXT, .input = "", .expected = '\n'},
    {.format = CopyFormat::CSV, .input = "\"a\nb\"\rc", .expected = '\r'},
    {.format = CopyFormat::CSV, .input = "\"a\"\"\r\"\r\n", .expected = '\n'},
    {.format = CopyFormat::CSV, .input = "a,b", .expected = '\n'},
  };
  const auto check = [](const CopyFormatOptions& options,
                        std::string_view input, char expected) {
    for (size_t split = 0; split <= input.size(); ++split) {
      const std::string_view pieces[] = {input.substr(0, split),
                                         input.substr(split)};
      ASSERT_EQ(FirstLineBreak(options, pieces), expected)
        << input << " escape " << options.escape << " split " << split;
    }
  };
  CopyFormatOptions options;
  for (const auto& test : kCases) {
    options.format = test.format;
    for (const char escape : {'"', '\\'}) {
      options.escape = escape;
      check(options, test.input, test.expected);
    }
  }
  options.format = CopyFormat::CSV;
  options.escape = '\\';
  check(options, "\"a\\\"\nb\"\r", '\r');
}

TEST(CopyFieldsTest, LongFirstLinesAgreeWithByteAtATimeSearch) {
  std::mt19937_64 rng{20261122};
  constexpr char kSpecials[] = {'\n', '\r', '"', '\\'};
  std::string input;
  input.reserve(600);
  std::vector<std::string_view> bytes;
  bytes.reserve(600);
  CopyFormatOptions options;
  for (size_t round = 0; round < 5000; ++round) {
    options.format = rng() % 2 ? CopyFormat::CSV : CopyFormat::TEXT;
    options.escape = rng() % 2 ? '"' : '\\';
    const auto sparsity = size_t{1} << (2 + rng() % 8);
    input.resize_and_overwrite(rng() % 600, [&](char* out, size_t size) {
      for (size_t i = 0; i < size; ++i) {
        out[i] = rng() % sparsity == 0 ? kSpecials[rng() % 4] : 'a';
      }
      return size;
    });
    bytes.clear();
    for (size_t i = 0; i < input.size(); ++i) {
      bytes.emplace_back(input.data() + i, 1);
    }
    const std::string_view whole[] = {input};
    ASSERT_EQ(FirstLineBreak(options, whole), FirstLineBreak(options, bytes))
      << "round " << round << " input " << absl::CEscape(input) << " csv "
      << (options.format == CopyFormat::CSV) << " escape " << options.escape;
  }
}

std::string_view BeforeEndMarker(std::string_view input) {
  char line_break = '\0';
  bool crlf = false;
  bool line_start = true;
  for (size_t i = 0; i < input.size(); ++i) {
    const char c = input[i];
    if (c != '\\') {
      if (line_break == '\0' && (c == '\n' || c == '\r')) {
        crlf = c == '\r' && i + 1 < input.size() && input[i + 1] == '\n';
        line_break = c == '\r' && !crlf ? '\r' : '\n';
      }
      line_start = line_break != '\0' && c == line_break;
      continue;
    }
    if (line_start && i + 2 < input.size() && input[i + 1] == '.') {
      const char next = input[i + 2];
      const bool end =
        line_break == '\0' ? next == '\n' || next == '\r'
        : !crlf ? next == line_break
                : next == '\r' && i + 3 < input.size() && input[i + 3] == '\n';
      if (end) {
        return input.substr(0, i);
      }
    }
    line_start = false;
    ++i;
  }
  return input;
}

std::string ScanForEndMarker(std::string_view input,
                             std::span<const size_t> cuts) {
  duckdb::CopyEndMarkerScanner scanner;
  std::string result;
  result.reserve(input.size());
  size_t from = 0;
  const auto scan = [&](size_t cut) {
    const auto scanned = scanner.Scan(input.substr(from, cut - from));
    absl::StrAppend(&result, scanned.carry, scanned.data);
    from = cut;
  };
  for (const auto cut : cuts) {
    scan(cut);
  }
  scan(input.size());
  result.append(scanner.Finish());
  return result;
}

TEST(CopyFieldsTest, StopsOnlyAtAnEndMarkerOnItsOwnLineAcrossSplits) {
  struct Case {
    std::string_view input;
    std::string_view expected;
  };
  constexpr Case kCases[] = {
    {.input = "a\n\\.\nb", .expected = "a\n"},
    {.input = "a\\\n\\.\nb", .expected = "a\\\n\\.\nb"},
    {.input = "\\.\r\nb", .expected = ""},
    {.input = "\\.", .expected = "\\."},
    {.input = "a\n\\.\r", .expected = "a\n\\.\r"},
    {.input = "\\\\.\nb", .expected = "\\\\.\nb"},
    {.input = "a\\.\nb", .expected = "a\\.\nb"},
    {.input = "x\\\\\n\\.\n", .expected = "x\\\\\n"},
    {.input = "\\\\\\.\n", .expected = "\\\\\\.\n"},
    {.input = "a\n\\.x\n\\.\n", .expected = "a\n\\.x\n"},
    {.input = "a\r\\.\nb\n", .expected = "a\r\\.\nb\n"},
    {.input = "\\", .expected = "\\"},
    {.input = "\\.\rb\n\\.\n", .expected = ""},
    {.input = "a\n\\.", .expected = "a\n\\."},
    {.input = "a\r\\.\rb", .expected = "a\r"},
    {.input = "a\r\n\\.\r\nb", .expected = "a\r\n"},
    {.input = "a\r\n\\.\nb\r\n", .expected = "a\r\n\\.\nb\r\n"},
    {.input = "a\r\n\\.\rb", .expected = "a\r\n\\.\rb"},
  };
  for (const auto& [input, expected] : kCases) {
    ASSERT_EQ(BeforeEndMarker(input), expected);
    for (size_t split = 0; split <= input.size(); ++split) {
      ASSERT_EQ(ScanForEndMarker(input, std::array{split}), expected)
        << "input " << absl::CEscape(input) << " split " << split;
    }
  }

  std::mt19937_64 rng{23};
  constexpr std::string_view kAlphabet = "\\\\\\.\n\r a";
  std::string input;
  input.reserve(300);
  std::vector<size_t> cuts;
  for (size_t round = 0; round < 20'000; ++round) {
    RandomInput(rng, 300, kAlphabet, input);
    cuts.clear();
    for (size_t at = rng() % 80; at < input.size(); at += 1 + rng() % 80) {
      cuts.push_back(at);
    }
    ASSERT_EQ(ScanForEndMarker(input, cuts), BeforeEndMarker(input))
      << "round " << round << " input " << absl::CEscape(input);
  }
}

TEST(CopyFieldsTest, ReadsNullAndDefaultMarkersLikePostgres) {
  CopyFromRules rules;
  rules.options.format = CopyFormat::CSV;
  rules.options.null_str.clear();
  rules.options.has_default = true;
  rules.options.default_str = "D";
  rules.force_not_null = {true, false};
  rules.force_null = {false, true};
  char out[16];
  std::string_view value;
  ASSERT_EQ(ReadCopyField(rules, 0, "", out, value), CopyFieldKind::VALUE);
  ASSERT_EQ(ReadCopyField(rules, 1, "", out, value), CopyFieldKind::NULL_VALUE);
  ASSERT_EQ(ReadCopyField(rules, 0, "\"\"", out, value), CopyFieldKind::VALUE);
  ASSERT_EQ(ReadCopyField(rules, 1, "\"\"", out, value),
            CopyFieldKind::NULL_VALUE);
  ASSERT_EQ(ReadCopyField(rules, 1, "D", out, value),
            CopyFieldKind::DEFAULT_VALUE);
  ASSERT_EQ(ReadCopyField(rules, 1, "\"D\"", out, value), CopyFieldKind::VALUE);
  ASSERT_EQ(value, "D");
  rules.options.format = CopyFormat::TEXT;
  rules.options.null_str = "\\N";
  ASSERT_EQ(ReadCopyField(rules, 0, "\\N", out, value),
            CopyFieldKind::NULL_VALUE);
  ASSERT_EQ(ReadCopyField(rules, 0, "\\\\N", out, value), CopyFieldKind::VALUE);
  ASSERT_EQ(value, "\\N");
}

std::string EncodeInChunks(TextEncoding encoding, std::string_view utf8,
                           size_t chunk) {
  duckdb::CopyEncoder encoder{encoding};
  std::string out;
  for (size_t at = 0; at < utf8.size(); at += chunk) {
    encoder.Encode(utf8.substr(at, chunk), out);
  }
  return out;
}

std::string ErrorOf(auto&& fn) {
  try {
    fn();
  } catch (const std::exception& ex) {
    return duckdb::ErrorData{ex}.RawMessage();
  }
  return "no error";
}

TEST(CopyFieldsTest, EncodesAllChunkSizes) {
  constexpr std::string_view kText = "a\xC3\xA9\xE2\x82\xAC\xF0\x9F\x98\x80z";
  struct Case {
    TextEncoding encoding;
    std::string_view expected;
  };
  constexpr Case kCases[] = {
    {.encoding = TextEncoding::UTF16_LE,
     .expected = {"\x61\x00\xE9\x00\xAC\x20\x3D\xD8\x00\xDE\x7A\x00", 12}},
    {.encoding = TextEncoding::UTF16_BE,
     .expected = {"\x00\x61\x00\xE9\x20\xAC\xD8\x3D\xDE\x00\x00\x7A", 12}},
    {.encoding = TextEncoding::UTF32_LE,
     .expected = {"\x61\x00\x00\x00\xE9\x00\x00\x00\xAC\x20\x00\x00\x00\xF6\x01"
                  "\x00\x7A\x00\x00\x00",
                  20}},
    {.encoding = TextEncoding::UTF32_BE,
     .expected = {"\x00\x00\x00\x61\x00\x00\x00\xE9\x00\x00\x20\xAC\x00\x01\xF6"
                  "\x00\x00\x00\x00\x7A",
                  20}},
  };
  for (const auto& [encoding, expected] : kCases) {
    SCOPED_TRACE(magic_enum::enum_name(encoding));
    for (size_t chunk = 1; chunk <= kText.size(); ++chunk) {
      ASSERT_EQ(EncodeInChunks(encoding, kText, chunk), expected) << chunk;
    }
  }
  constexpr std::string_view kUtf8 = "caf\xC3\xA9 na\xC3\xAFve \xC3\xBF";
  for (size_t chunk = 1; chunk <= kUtf8.size(); ++chunk) {
    ASSERT_EQ(EncodeInChunks(TextEncoding::LATIN1, kUtf8, chunk),
              "caf\xE9 na\xEFve \xFF")
      << chunk;
  }
}

TEST(CopyFieldsTest, ReportsUnrepresentableCharactersAndInvalidUtf8) {
  const auto latin1 = [](std::string_view utf8, size_t chunk) {
    return ErrorOf([&] { EncodeInChunks(TextEncoding::LATIN1, utf8, chunk); });
  };
  ASSERT_EQ(latin1("a\xC3\xA9\xE2\x82\xAC", 64),
            "character with byte sequence 0xe2 0x82 0xac in encoding \"UTF8\" "
            "has no equivalent in encoding \"LATIN1\"");
  ASSERT_EQ(latin1("\xC3\xBF\xC4\x80", 64),
            "character with byte sequence 0xc4 0x80 in encoding \"UTF8\" has "
            "no equivalent in encoding \"LATIN1\"");
  ASSERT_EQ(
    latin1("\xF0\x9F\x98\x80", 1),
    "character with byte sequence 0xf0 0x9f 0x98 0x80 in encoding \"UTF8\" "
    "has no equivalent in encoding \"LATIN1\"");
  ASSERT_EQ(latin1("ab\x80", 64),
            "invalid byte sequence for encoding \"UTF8\": 0x80");
  ASSERT_EQ(
    ErrorOf([] { EncodeInChunks(TextEncoding::UTF16_LE, "ab\x80", 64); }),
    "invalid byte sequence for encoding \"UTF8\": 0x80");
}

TEST(CopyFieldsTest, RecognizesPostgresEncodingNames) {
  struct Name {
    const char* input;
    const char* canonical;
  };
  constexpr Name kNames[] = {
    {.input = "UTF8", .canonical = "utf-8"},
    {.input = "utf-8", .canonical = "utf-8"},
    {.input = "Unicode", .canonical = "utf-8"},
    {.input = "SQL_ASCII", .canonical = "utf-8"},
    {.input = "LATIN1", .canonical = "latin-1"},
    {.input = "ISO_8859_1", .canonical = "latin-1"},
    {.input = "UTF16", .canonical = "utf-16le"},
    {.input = "utf-16le", .canonical = "utf-16le"},
    {.input = "UTF-16BE", .canonical = "utf-16be"},
    {.input = "utf32", .canonical = "utf-32le"},
    {.input = "UTF32LE", .canonical = "utf-32le"},
    {.input = "utf_32_be", .canonical = "utf-32be"},
  };
  for (const auto& [input, canonical] : kNames) {
    const std::string name{input};
    const std::string expected{canonical};
    ASSERT_EQ(duckdb::CopyEncodingName(name, true), expected);
    ASSERT_EQ(duckdb::CopyEncodingName(name, false), expected);
    ASSERT_EQ(
      duckdb::CopyEncodingTitle(expected),
      absl::AsciiStrToUpper(absl::StrReplaceAll(expected, {{"-", ""}})));
  }
  ASSERT_EQ(ErrorOf([] { duckdb::CopyEncodingName("WIN1252", true); }),
            "COPY ENCODING \"WIN1252\" is not supported");
  ASSERT_EQ(ErrorOf([] { duckdb::CopyEncodingName("nope", true); }),
            "argument to option \"encoding\" must be a valid encoding name");
  ASSERT_EQ(duckdb::CopyEncodingName("Shift-JIS", false), "shift-jis");
  ASSERT_FALSE(duckdb::CopyOutputEncoding("utf-8"));
  ASSERT_EQ(duckdb::CopyOutputEncoding("latin-1"), TextEncoding::LATIN1);
  ASSERT_EQ(duckdb::CopyOutputEncoding("utf-16be"), TextEncoding::UTF16_BE);
  ASSERT_EQ(duckdb::CopyOutputEncoding("utf-32le"), TextEncoding::UTF32_LE);
}

TEST(CopyFieldsTest, HexAndOctalEscapesStopAtNonDigits) {
  char out[64];
  bool escaped_high_or_nul = false;
  ASSERT_EQ(
    UnescapePostgresText("\\x!\\xab\\xAB\\xfg\\x4", out, escaped_high_or_nul),
    "x!\xAB\xAB\x0Fg\x04");
  ASSERT_TRUE(escaped_high_or_nul);
  ASSERT_EQ(UnescapePostgresText("\\1!", out, escaped_high_or_nul), "\x01!");
  ASSERT_FALSE(escaped_high_or_nul);
}

TEST(CopyFieldsTest, LineBreakSearchHandlesEscapeAcrossPieces) {
  CopyFormatOptions options;
  options.format = CopyFormat::CSV;
  options.escape = '\\';
  for (const std::string_view second : {"\\b\"\r", "nb\"\r"}) {
    const std::string_view pieces[] = {"\"a\\", second};
    ASSERT_EQ(FirstLineBreak(options, pieces), '\r') << absl::CEscape(second);
  }
}

TEST(CopyFieldsTest, TruncatesLongValuesAtCharacterBoundaries) {
  ASSERT_EQ(duckdb::CopyPrintout(absl::StrCat("a", std::string(150, '\x80'))),
            "...");
  const std::string prefix(99, 'a');
  ASSERT_EQ(duckdb::CopyPrintout(absl::StrCat(prefix, "\xC3\xA9z")),
            absl::StrCat(prefix, "..."));
}

TEST(CopyFieldsTest, ReportsInvalidTrailingContinuationBytes) {
  duckdb::CopyEncoder encoder{TextEncoding::LATIN1};
  std::string out;
  encoder.Encode("", out);
  ASSERT_TRUE(out.empty());
  ASSERT_EQ(ErrorOf([] { EncodeInChunks(TextEncoding::LATIN1, "\x80", 1); }),
            "invalid byte sequence for encoding \"UTF8\": 0x80");
  ASSERT_EQ(ErrorOf([] {
              EncodeInChunks(TextEncoding::UTF16_LE, "a\x80\x80\x80\x80", 64);
            }),
            "invalid byte sequence for encoding \"UTF8\": 0x80");
  ASSERT_EQ(
    ErrorOf([] { EncodeInChunks(TextEncoding::UTF32_LE, "ab\x80", 64); }),
    "invalid byte sequence for encoding \"UTF8\": 0x80");
}

TEST(CopyFieldsTest, BinaryRejectsTextAndCsvOptionSpellings) {
  const auto refused = [](const char* key) {
    duckdb::identifier_map_t<std::vector<duckdb::Value>> options;
    options[key].emplace_back("x");
    return ErrorOf([&] {
      duckdb::ParseCopyFormatOptions(CopyFormat::BINARY, true, options);
    });
  };
  for (const auto key : {"delim", "sep", "separator"}) {
    ASSERT_EQ(refused(key), "cannot specify DELIMITER in BINARY mode");
  }
  ASSERT_EQ(refused("nullstr"), "cannot specify NULL in BINARY mode");
  ASSERT_EQ(refused("escape"), "COPY ESCAPE requires CSV mode");
  ASSERT_EQ(refused("force_quote"), "COPY FORCE_QUOTE requires CSV mode");
  ASSERT_EQ(refused("force_not_null"), "COPY FORCE_NOT_NULL requires CSV mode");
  ASSERT_EQ(refused("force_null"), "COPY FORCE_NULL requires CSV mode");
}

}  // namespace
