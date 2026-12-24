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

#include "pg/catalog/functions/pg_catalog/regproc.h"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <array>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/pg/catalog/builtin_types.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <limits>
#include <span>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/definition.h"
#include "catalog/print.h"
#include "catalog/relation.h"
#include "pg/catalog/builtin/builtin.h"
#include "pg/catalog/engine/builtin_functions.h"
#include "pg/catalog/functions/functions.h"
#include "pg/catalog/functions/pg_catalog/format_type.h"
#include "pg/catalog/utils/lookup.h"
#include "pg/sql_utils.h"

using irs::pg::kBit;
using irs::pg::kBpchar;
using irs::pg::kInterval;
using irs::pg::kInvalidOid;
using irs::pg::kNumeric;
using irs::pg::kPgCatalogSchema;
using irs::pg::kSystemNamespaces;
using irs::pg::kTime;
using irs::pg::kTimestamp;
using irs::pg::kTimestamptz;
using irs::pg::kTimetz;
using irs::pg::kVarbit;
using irs::pg::kVarchar;
using irs::pg::kVarHdrSz;
using irs::pg::RegKind;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr size_t kMaxFunctionArgs = 100;
constexpr int32_t kMaxAttrSize = 10 * 1024 * 1024;
constexpr int32_t kMaxNumericPrecision = 1000;
constexpr int32_t kMinNumericScale = -1000;
constexpr int32_t kMaxNumericScale = 1000;
constexpr int32_t kMaxTimePrecision = 6;

using NameParts = std::vector<duckdb::Identifier>;

OutText OutName(std::string_view name) {
  if (RequiresQuotes(name)) {
    return QuoteIdentifier(name);
  }
  return name;
}

OutText ShortestName(const Session& session, Oid schema, NameSet set,
                     std::string_view name) {
  if (session.lookup.LeadsTo(schema, set, name)) {
    return OutName(name);
  }
  return QualifiedOutName(session, schema, name);
}

std::nullopt_t Miss(irs::pg::SqlErrorData* soft_error,
                    irs::pg::SqlErrorData error) {
  if (!soft_error) {
    THROW_SQL_ERROR_FROM_DATA(std::move(error));
  }
  *soft_error = std::move(error);
  return std::nullopt;
}

std::string Joined(std::span<const duckdb::Identifier> parts) {
  return absl::StrJoin(parts, ".", duckdb::IdentifierNameFormatter{});
}

std::string Joined(const duckdb::QualifiedName& name) {
  return Joined(name.Parts());
}

std::nullopt_t MissOfServer(irs::pg::SqlErrorData* soft_error,
                            std::string_view noun,
                            const duckdb::QualifiedName& name) {
  return Miss(soft_error,
              SQL_ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                             ERR_MSG(noun, " \"", Joined(name),
                                     "\" is on a server and has no oid")));
}

std::optional<NameParts> ParseParts(std::string_view text,
                                    irs::pg::SqlErrorData* soft_error) {
  auto parts = duckdb::QualifiedName::SplitParts(text);
  if (!parts) {
    return Miss(soft_error, SQL_ERROR_DATA(ERR_CODE(ERRCODE_INVALID_NAME),
                                           ERR_MSG("invalid name syntax")));
  }
  return parts;
}

std::optional<duckdb::QualifiedName> ParseName(
  std::string_view text, irs::pg::SqlErrorData* soft_error) {
  auto parts = ParseParts(text, soft_error);
  if (!parts) {
    return std::nullopt;
  }
  return duckdb::QualifiedName::FromParts(std::move(*parts));
}

enum class TokenKind : uint8_t {
  End,
  Word,
  Quoted,
  Number,
  Symbol,
};

struct Token {
  TokenKind kind;
  std::string text;
};

[[noreturn]] void ThrowSyntaxError(const Token& token) {
  if (token.kind == TokenKind::End) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("syntax error at end of input"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("syntax error at or near \"", token.text, "\""));
}

bool IsWordStart(char c) {
  return absl::ascii_isalpha(c) || c == '_' ||
         static_cast<unsigned char>(c) >= 0x80;
}

std::vector<Token> Tokenize(std::string_view text) {
  std::vector<Token> tokens;
  duckdb::idx_t pos = 0;
  while (true) {
    while (pos < text.size() && absl::ascii_isspace(text[pos])) {
      ++pos;
    }
    if (pos == text.size()) {
      break;
    }
    const char c = text[pos];
    if (c == '"') {
      std::string name;
      if (!duckdb::StringUtil::TryParseQuotedString(text, pos, name)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("unterminated quoted identifier at or near \"",
                                text.substr(pos), "\""));
      }
      if (name.empty()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("zero-length delimited identifier at or near \"\"\"\""));
      }
      tokens.emplace_back(
        Token{.kind = TokenKind::Quoted, .text = std::move(name)});
    } else if (IsWordStart(c)) {
      const auto start = pos;
      while (pos < text.size() &&
             (IsWordStart(text[pos]) || absl::ascii_isdigit(text[pos]) ||
              text[pos] == '$')) {
        ++pos;
      }
      tokens.emplace_back(
        Token{.kind = TokenKind::Word,
              .text = absl::AsciiStrToLower(text.substr(start, pos - start))});
    } else if (absl::ascii_isdigit(c)) {
      const auto start = pos++;
      while (pos < text.size() && absl::ascii_isdigit(text[pos])) {
        ++pos;
      }
      tokens.emplace_back(
        Token{.kind = TokenKind::Number,
              .text = std::string{text.substr(start, pos - start)}});
    } else {
      tokens.emplace_back(
        Token{.kind = TokenKind::Symbol, .text = std::string(1, c)});
      ++pos;
    }
  }
  tokens.emplace_back(Token{.kind = TokenKind::End, .text = {}});
  return tokens;
}

struct ParsedType {
  NameParts names;
  bool keyword = false;
  std::vector<std::string> typmods;
  bool array = false;
};

class TypeParser {
 public:
  explicit TypeParser(std::string_view text) : _tokens{Tokenize(text)} {}

  std::optional<ParsedType> Parse() {
    if (IsWord(0, "setof")) {
      return std::nullopt;
    }
    auto type = Simple();
    Bounds(type);
    if (Peek(0).kind != TokenKind::End) {
      ThrowSyntaxError(Peek(0));
    }
    return type;
  }

 private:
  const Token& Peek(size_t ahead) const {
    return _tokens[std::min(_pos + ahead, _tokens.size() - 1)];
  }

  bool IsWord(size_t ahead, std::string_view word) const {
    const auto& token = Peek(ahead);
    return token.kind == TokenKind::Word && token.text == word;
  }

  bool IsSymbol(size_t ahead, char symbol) const {
    const auto& token = Peek(ahead);
    return token.kind == TokenKind::Symbol && token.text.front() == symbol;
  }

  bool AcceptWord(std::string_view word) {
    if (!IsWord(0, word)) {
      return false;
    }
    ++_pos;
    return true;
  }

  bool AcceptSymbol(char symbol) {
    if (!IsSymbol(0, symbol)) {
      return false;
    }
    ++_pos;
    return true;
  }

  void ExpectWord(std::string_view word) {
    if (!AcceptWord(word)) {
      ThrowSyntaxError(Peek(0));
    }
  }

  void ExpectSymbol(char symbol) {
    if (!AcceptSymbol(symbol)) {
      ThrowSyntaxError(Peek(0));
    }
  }

  int32_t ExpectNumber() {
    const auto& token = Peek(0);
    int32_t value = 0;
    if (token.kind != TokenKind::Number ||
        !absl::SimpleAtoi(token.text, &value)) {
      ThrowSyntaxError(token);
    }
    ++_pos;
    return value;
  }

  std::string Typmod() {
    if (AcceptSymbol('-')) {
      const auto& token = Peek(0);
      if (token.kind == TokenKind::Word || token.kind == TokenKind::Quoted) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("type modifiers must be simple constants or identifiers"));
      }
      if (token.kind != TokenKind::Number) {
        ThrowSyntaxError(token);
      }
      return absl::StrCat("-", _tokens[_pos++].text);
    }
    const auto& token = Peek(0);
    if (token.kind == TokenKind::End || token.kind == TokenKind::Symbol) {
      ThrowSyntaxError(token);
    }
    return std::move(_tokens[_pos++].text);
  }

  std::string ExpectName() {
    const auto& token = Peek(0);
    if (token.kind != TokenKind::Word && token.kind != TokenKind::Quoted) {
      ThrowSyntaxError(token);
    }
    return std::move(_tokens[_pos++].text);
  }

  static ParsedType Keyword(std::string_view name) {
    return {.names = {duckdb::Identifier{name}}, .keyword = true};
  }

  ParsedType Simple() {
    if (Peek(0).kind == TokenKind::Word) {
      if (auto type = KeywordType()) {
        return std::move(*type);
      }
    }
    ParsedType type;
    type.names.emplace_back(ExpectName());
    while (AcceptSymbol('.')) {
      type.names.emplace_back(ExpectName());
    }
    Typmods(type);
    return type;
  }

  std::optional<ParsedType> KeywordType() {
    const auto& word = Peek(0).text;
    if (word == "int" || word == "integer") {
      ++_pos;
      return Keyword("int4");
    }
    if (word == "smallint") {
      ++_pos;
      return Keyword("int2");
    }
    if (word == "bigint") {
      ++_pos;
      return Keyword("int8");
    }
    if (word == "real") {
      ++_pos;
      return Keyword("float4");
    }
    if (word == "boolean") {
      ++_pos;
      return Keyword("bool");
    }
    if (word == "float") {
      ++_pos;
      return Float();
    }
    if (word == "double" && IsWord(1, "precision")) {
      _pos += 2;
      return Keyword("float8");
    }
    if (word == "decimal" || word == "dec" || word == "numeric") {
      ++_pos;
      auto type = Keyword("numeric");
      Typmods(type);
      return type;
    }
    if (word == "varchar") {
      ++_pos;
      auto type = Keyword("varchar");
      Length(type);
      return type;
    }
    if (word == "bit") {
      ++_pos;
      return Varying("bit", "varbit", false);
    }
    if (word == "character" || word == "char" || word == "nchar") {
      ++_pos;
      return Varying("bpchar", "varchar", true);
    }
    if (word == "national") {
      if (!IsWord(1, "character") && !IsWord(1, "char")) {
        ThrowSyntaxError(Peek(1));
      }
      _pos += 2;
      return Varying("bpchar", "varchar", true);
    }
    if (word == "timestamp" || word == "time") {
      const bool timestamp = word == "timestamp";
      ++_pos;
      return Datetime(timestamp);
    }
    if (word == "interval") {
      ++_pos;
      return Interval();
    }
    return std::nullopt;
  }

  ParsedType Float() {
    if (!AcceptSymbol('(')) {
      return Keyword("float8");
    }
    const auto precision = ExpectNumber();
    ExpectSymbol(')');
    if (precision < 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("precision for type float must be at least 1 bit"));
    }
    if (precision <= 24) {
      return Keyword("float4");
    }
    if (precision <= 53) {
      return Keyword("float8");
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("precision for type float must be less than 54 bits"));
  }

  ParsedType Varying(std::string_view fixed, std::string_view varying,
                     bool length) {
    const bool is_varying = AcceptWord("varying");
    auto type = Keyword(is_varying ? varying : fixed);
    if (length) {
      Length(type);
    } else {
      Typmods(type);
    }
    if (type.typmods.empty() && !is_varying) {
      type.typmods.emplace_back("1");
    }
    return type;
  }

  bool AcceptZone(std::string_view word) {
    return IsWord(1, "time") && AcceptWord(word);
  }

  ParsedType Datetime(bool timestamp) {
    std::vector<std::string> typmods;
    if (AcceptSymbol('(')) {
      typmods.emplace_back(absl::StrCat(ExpectNumber()));
      ExpectSymbol(')');
    }
    const bool zone = AcceptZone("with");
    if (zone || AcceptZone("without")) {
      ExpectWord("time");
      ExpectWord("zone");
    }
    auto type = Keyword(timestamp ? (zone ? "timestamptz" : "timestamp")
                                  : (zone ? "timetz" : "time"));
    type.typmods = std::move(typmods);
    return type;
  }

  std::optional<size_t> IntervalField() const {
    const auto& token = Peek(0);
    if (token.kind != TokenKind::Word) {
      return std::nullopt;
    }
    const auto it = absl::c_find_if(
      kIntervalFields,
      [&](const IntervalRange& field) { return field.fields == token.text; });
    if (it == kIntervalFields.end()) {
      return std::nullopt;
    }
    return it - kIntervalFields.begin();
  }

  ParsedType Interval() {
    auto type = Keyword("interval");
    if (AcceptSymbol('(')) {
      const auto precision = ExpectNumber();
      ExpectSymbol(')');
      type.typmods = {absl::StrCat(kIntervalFullRange),
                      absl::StrCat(precision)};
      return type;
    }
    const auto first = IntervalField();
    if (!first) {
      return type;
    }
    ++_pos;
    auto last = *first;
    const auto first_mask = kIntervalFields[*first].mask;
    if (first_mask != kIntervalMonth && first_mask != kIntervalSecond &&
        AcceptWord("to")) {
      const auto to = IntervalField();
      if (!to || (first_mask == kIntervalYear
                    ? kIntervalFields[*to].mask != kIntervalMonth
                    : *to <= *first)) {
        ThrowSyntaxError(Peek(0));
      }
      ++_pos;
      last = *to;
    }
    int32_t mask = 0;
    for (auto i = *first; i <= last; ++i) {
      mask |= kIntervalFields[i].mask;
    }
    type.typmods.emplace_back(absl::StrCat(mask));
    if (kIntervalFields[last].mask == kIntervalSecond && AcceptSymbol('(')) {
      type.typmods.emplace_back(absl::StrCat(ExpectNumber()));
      ExpectSymbol(')');
    }
    return type;
  }

  void Length(ParsedType& type) {
    if (AcceptSymbol('(')) {
      type.typmods.emplace_back(absl::StrCat(ExpectNumber()));
      ExpectSymbol(')');
    }
  }

  void Typmods(ParsedType& type) {
    if (!AcceptSymbol('(')) {
      return;
    }
    do {
      type.typmods.emplace_back(Typmod());
    } while (AcceptSymbol(','));
    ExpectSymbol(')');
  }

  void Bounds(ParsedType& type) {
    if (AcceptWord("array")) {
      if (AcceptSymbol('[')) {
        ExpectNumber();
        ExpectSymbol(']');
      }
      type.array = true;
      return;
    }
    while (AcceptSymbol('[')) {
      if (Peek(0).kind == TokenKind::Number) {
        ExpectNumber();
      }
      ExpectSymbol(']');
      type.array = true;
    }
  }

  std::vector<Token> _tokens;
  size_t _pos = 0;
};

[[noreturn]] void ThrowInvalidTypmod(std::string_view message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(message));
}

int32_t LengthTypmod(std::span<const int32_t> typmods, std::string_view name,
                     int32_t max, int32_t header) {
  if (typmods.size() != 1) {
    ThrowInvalidTypmod("invalid type modifier");
  }
  const auto length = typmods.front();
  if (length < 1) {
    ThrowInvalidTypmod(
      absl::StrCat("length for type ", name, " must be at least 1"));
  }
  if (length > max) {
    ThrowInvalidTypmod(
      absl::StrCat("length for type ", name, " cannot exceed ", max));
  }
  return length + header;
}

int32_t NumericTypmodIn(std::span<const int32_t> typmods) {
  if (typmods.size() > 2) {
    ThrowInvalidTypmod("invalid NUMERIC type modifier");
  }
  const auto precision = typmods[0];
  if (precision < 1 || precision > kMaxNumericPrecision) {
    ThrowInvalidTypmod(absl::StrCat("NUMERIC precision ", precision,
                                    " must be between 1 and ",
                                    kMaxNumericPrecision));
  }
  const auto scale = typmods.size() == 2 ? typmods[1] : 0;
  if (scale < kMinNumericScale || scale > kMaxNumericScale) {
    ThrowInvalidTypmod(absl::StrCat("NUMERIC scale ", scale,
                                    " must be between ", kMinNumericScale,
                                    " and ", kMaxNumericScale));
  }
  return irs::pg::NumericTypmod(precision, scale);
}

int32_t TimeTypmod(std::span<const int32_t> typmods, std::string_view name,
                   bool zone) {
  if (typmods.size() != 1) {
    ThrowInvalidTypmod("invalid type modifier");
  }
  const auto precision = typmods.front();
  if (precision < 0) {
    ThrowInvalidTypmod(absl::StrCat(name, "(", precision, ")",
                                    zone ? " WITH TIME ZONE" : "",
                                    " precision must not be negative"));
  }
  return std::min(precision, kMaxTimePrecision);
}

int32_t IntervalTypmod(std::span<const int32_t> typmods) {
  if (typmods.size() > 2 ||
      (typmods[0] != kIntervalFullRange &&
       absl::c_none_of(kIntervalRanges, [&](const IntervalRange& range) {
         return range.mask == typmods[0];
       }))) {
    ThrowInvalidTypmod("invalid INTERVAL type modifier");
  }
  const auto range = typmods[0];
  if (typmods.size() == 1) {
    return range == kIntervalFullRange ? -1
                                       : (range << 16) | kIntervalFullPrecision;
  }
  const auto precision = typmods[1];
  if (precision < 0) {
    ThrowInvalidTypmod(
      absl::StrCat("INTERVAL(", precision, ") precision must not be negative"));
  }
  return (range << 16) | std::min(precision, kMaxTimePrecision);
}

constexpr std::array kTypmodTypes{kBpchar,      kVarchar, kBit,    kVarbit,
                                  kNumeric,     kTime,    kTimetz, kTimestamp,
                                  kTimestamptz, kInterval};

int32_t TypmodIn(uint64_t oid, std::span<const std::string> texts,
                 std::string_view display) {
  if (texts.empty()) {
    return -1;
  }
  if (!absl::c_linear_search(kTypmodTypes, oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("type modifier is not allowed for type \"", display, "\""));
  }
  std::vector<int32_t> typmods;
  typmods.reserve(texts.size());
  for (const auto& text : texts) {
    typmods.emplace_back(ParseInt4(text));
  }
  if (oid == kBpchar) {
    return LengthTypmod(typmods, "char", kMaxAttrSize, kVarHdrSz);
  }
  if (oid == kVarchar) {
    return LengthTypmod(typmods, "varchar", kMaxAttrSize, kVarHdrSz);
  }
  if (oid == kBit) {
    return LengthTypmod(typmods, "bit", kMaxAttrSize * 8, 0);
  }
  if (oid == kVarbit) {
    return LengthTypmod(typmods, "varbit", kMaxAttrSize * 8, 0);
  }
  if (oid == kNumeric) {
    return NumericTypmodIn(typmods);
  }
  if (oid == kTime || oid == kTimetz) {
    return TimeTypmod(typmods, "TIME", oid == kTimetz);
  }
  if (oid == kTimestamp || oid == kTimestamptz) {
    return TimeTypmod(typmods, "TIMESTAMP", oid == kTimestamptz);
  }
  SDB_ASSERT(oid == kInterval);
  return IntervalTypmod(typmods);
}

struct OwnType {
  const Object* object = nullptr;
  bool array = false;
};

OwnType FindOwnType(const Session& session, uint64_t oid) {
  if (oid < irs::pg::kMaxSystem) {
    return {};
  }
  const auto* object = FindShownOwner(session, oid);
  if (!object) {
    return {};
  }
  if (TypeOidOf(*object) == oid) {
    return {.object = object};
  }
  return ArrayTypeOf(*object) == oid ? OwnType{.object = object, .array = true}
                                     : OwnType{};
}

const irs::pg::BuiltinType* FindBuiltinTypeNamed(
  const duckdb::QualifiedName& name) {
  if (name.temporary) {
    return nullptr;
  }
  const auto* schema =
    name.schema.empty()
      ? &kSystemNamespaces.front()
      : FindSystemObject(kSystemNamespaces, name.schema.GetIdentifierName());
  return schema ? FindBuiltinType(schema->oid, name.name) : nullptr;
}

std::optional<uint64_t> FindTypeNamed(const Session& session,
                                      const duckdb::QualifiedName& name,
                                      irs::pg::SqlErrorData* soft_error) {
  const auto* found = session.lookup.Find(NameSet::Types, {.name = name});
  if (found && !catalog::IsBuiltin(found->header.oid)) {
    if (found->header.oid == 0) {
      return MissOfServer(soft_error, "type", name);
    }
    return found->header.name == std::string_view{name.name}
             ? TypeOidOf(*found)
             : ArrayTypeOf(*found);
  }
  if (const auto* builtin = FindBuiltinTypeNamed(name);
      builtin && (found || name.place.empty())) {
    return static_cast<uint64_t>(builtin->oid);
  }
  return found ? irs::pg::CatalogTypeOid(
                   found->As<catalog::TypeDefinition>().type)
               : kInvalidOid;
}

uint64_t ArrayOf(const Session& session, uint64_t oid) {
  if (const auto* builtin = FindBuiltinType(static_cast<int64_t>(oid))) {
    return static_cast<uint64_t>(builtin->array);
  }
  const auto type = FindOwnType(session, oid);
  return type.object && !type.array ? ArrayTypeOf(*type.object) : kInvalidOid;
}

struct ResolvedType {
  uint64_t oid;
  int32_t typmod;
};

std::optional<ResolvedType> ResolveType(const Session& session,
                                        std::string_view text,
                                        irs::pg::SqlErrorData* soft_error) {
  const auto invalid = [&] {
    return Miss(soft_error,
                SQL_ERROR_DATA(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                               ERR_MSG("invalid type name \"", text, "\"")));
  };
  if (absl::c_all_of(text, absl::ascii_isspace)) {
    return invalid();
  }
  auto parsed = TypeParser{text}.Parse();
  if (!parsed) {
    return invalid();
  }
  const auto display =
    absl::StrCat(Joined(parsed->names), parsed->array ? "[]" : "");
  const auto unknown = [&] {
    return Miss(soft_error, SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                                           ERR_MSG("type \"", display,
                                                   "\" does not exist")));
  };
  const auto element = [&] -> std::optional<uint64_t> {
    if (parsed->keyword) {
      const auto* builtin =
        FindBuiltinType(kPgCatalogSchema, parsed->names.front());
      SDB_ASSERT(builtin);
      return static_cast<uint64_t>(builtin->oid);
    }
    const auto name =
      duckdb::QualifiedName::FromParts(std::move(parsed->names));
    if (!name.schema.empty() && name.place.empty() && !name.temporary) {
      const duckdb::QualifiedName schema{name.schema};
      if (!session.lookup.Find(NameSet::Schemas, {.name = schema})) {
        return Miss(soft_error,
                    SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                                   ERR_MSG("schema \"", Joined(schema),
                                           "\" does not exist")));
      }
    }
    return FindTypeNamed(session, name, soft_error);
  }();
  if (!element) {
    return std::nullopt;
  }
  if (*element == kInvalidOid) {
    return unknown();
  }
  const auto typmod = TypmodIn(*element, parsed->typmods, display);
  if (!parsed->array) {
    return ResolvedType{.oid = *element, .typmod = typmod};
  }
  const auto array = ArrayOf(session, *element);
  if (array == kInvalidOid) {
    return unknown();
  }
  return ResolvedType{.oid = array, .typmod = typmod};
}

OutText BuiltinTypeName(const Session& session,
                        const irs::pg::BuiltinType& builtin, bool qualify) {
  const auto schema = static_cast<Oid>(builtin.nsp);
  if (qualify) {
    return QualifiedOutName(session, schema, builtin.name);
  }
  return ShortestName(session, schema, NameSet::Types, builtin.name);
}

OutText OwnTypeName(const Session& session, const OwnType& type,
                    std::optional<int32_t> typmod, bool qualify) {
  const auto schema = session.View().SchemaOf(*type.object);
  const std::string_view name = type.object->header.name;
  auto text = qualify
                ? OutText{QualifiedOutName(session, schema, name)}
                : ShortestName(session, schema, NameSet::Types, name);
  const std::string_view suffix = type.array ? "[]" : "";
  if (typmod && *typmod >= 0) {
    return absl::StrCat(AsView(text), "(", *typmod, ")", suffix);
  }
  if (type.array) {
    return absl::StrCat(AsView(text), suffix);
  }
  return text;
}

OutText FormatType(const Session& session, uint64_t oid, bool qualify) {
  if (oid == kInvalidOid) {
    return std::string_view{"-"};
  }
  if (const auto* builtin = FindBuiltinType(static_cast<int64_t>(oid))) {
    if (builtin->IsArray()) {
      return absl::StrCat(
        AsView(
          FormatType(session, static_cast<uint64_t>(builtin->elem), qualify)),
        "[]");
    }
    if (const auto name = irs::pg::SqlTypeName(builtin->oid); !name.empty()) {
      return name;
    }
    return BuiltinTypeName(session, *builtin, qualify);
  }
  if (const auto type = FindOwnType(session, oid); type.object) {
    return OwnTypeName(session, type, std::nullopt, qualify);
  }
  return absl::StrCat(oid);
}

OutText ClassOut(const Session& session, uint64_t oid) {
  const auto relation = FindRelation(session, oid);
  if (!relation) {
    return absl::StrCat(oid);
  }
  const auto& object = *relation.object;
  return ShortestName(session, session.View().SchemaOf(object),
                      NameSet::Relations,
                      relation.key ? relation.key->name : object.header.name);
}

std::optional<uint64_t> ClassIn(const Session& session, std::string_view text,
                                irs::pg::SqlErrorData* soft_error) {
  auto parts = ParseParts(text, soft_error);
  if (!parts) {
    return std::nullopt;
  }
  if (parts->size() > 4 ||
      (parts->size() == 4 && parts->front() != catalog::kTemporarySchema)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("improper relation name (too many dotted names): ",
                            Joined(*parts)));
  }
  const auto name = duckdb::QualifiedName::FromParts(std::move(*parts));
  const catalog::Asked asked{.name = name};
  const auto found = soft_error
                       ? session.lookup.FindRelation(asked)
                       : std::optional{session.lookup.GetRelation(asked)};
  if (!found) {
    return Miss(soft_error,
                SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                               ERR_MSG("relation \"", Joined(name),
                                       "\" does not exist")));
  }
  using Found = std::optional<uint64_t>;
  return std::visit(
    absl::Overload{
      [](const catalog::LocalRelation& relation) -> Found {
        return relation.part != 0 ? relation.part
                                  : relation.object->header.oid;
      },
      [](const catalog::SystemRelation& relation) -> Found {
        return relation.object->header.oid;
      },
      [&](const catalog::RemoteRelation&) -> Found {
        return MissOfServer(soft_error, "relation", name);
      },
    },
    *found);
}

struct Proc {
  std::span<const duckdb::idx_t> Types() const noexcept {
    return own_types.empty() ? builtin_types : own_types;
  }

  uint64_t oid = 0;
  Oid schema = 0;
  std::string_view name;
  std::span<const duckdb::idx_t> builtin_types;
  std::vector<duckdb::idx_t> own_types;
};

Proc ProcOf(const BuiltinFunction& function) {
  return {
    .oid = function.oid,
    .schema = static_cast<Oid>(function.nsp),
    .name = function.name,
    .builtin_types = function.argtypes,
  };
}

Proc ProcOf(const Object& function) {
  const auto& header = function.header;
  Proc proc{.oid = header.oid, .schema = header.parent, .name = header.name};
  for (const auto& parameter :
       function.As<catalog::FunctionDefinition>().parameters) {
    if (parameter.IsInput()) {
      proc.own_types.push_back(TypeOidOf(parameter));
    }
  }
  return proc;
}

std::optional<Proc> FindProc(const Session& session, uint64_t oid) {
  if (const auto* builtin = BuiltinFunctions::Get().Find(oid)) {
    return ProcOf(*builtin);
  }
  const auto* function = FindShown(session, oid, Kind::Function);
  return function ? std::optional{ProcOf(*function)} : std::nullopt;
}

std::vector<Proc> FindProcs(const Session& session,
                            const duckdb::QualifiedName& name,
                            const std::vector<duckdb::LogicalType>* types) {
  std::vector<Proc> procs;
  const auto add = [&](Proc proc) {
    if (absl::c_none_of(procs, [&](const Proc& other) {
          return absl::c_equal(other.Types(), proc.Types());
        })) {
      procs.push_back(std::move(proc));
    }
  };
  const auto& builtins = BuiltinFunctions::Get();
  const auto add_builtins = [&](const Object* object) {
    for (const auto index : builtins.Named(name.name)) {
      if (const auto& function = builtins.All()[index];
          function.object == object) {
        add(ProcOf(function));
      }
    }
  };
  if (!name.temporary && name.place.empty() &&
      (name.schema.empty() ||
       name.schema == irs::StaticStrings::kPgCatalogSchema)) {
    add_builtins(nullptr);
  }
  for (const auto* found :
       session.lookup.FindFunctions({.name = name}, {.types = types})) {
    if (catalog::IsBuiltin(found->header.oid)) {
      add_builtins(found);
    } else {
      add(ProcOf(*found));
    }
  }
  return procs;
}

std::vector<duckdb::LogicalType> LogicalTypes(
  const Session& session, std::span<const duckdb::idx_t> oids) {
  std::vector<duckdb::LogicalType> types;
  types.reserve(oids.size());
  for (const auto oid : oids) {
    auto& type = types.emplace_back(duckdb::LogicalTypeId::UNKNOWN);
    if (const auto* builtin = FindBuiltinType(static_cast<int64_t>(oid))) {
      if (auto logical = BuiltinLogicalType(*builtin);
          logical.id() != duckdb::LogicalTypeId::INVALID) {
        type = std::move(logical);
      }
    } else if (const auto own = FindOwnType(session, oid); own.object) {
      type = duckdb::TypeOf(*own.object, static_cast<Oid>(oid));
    }
  }
  return types;
}

const Proc* FindSignature(std::span<const Proc> procs,
                          std::span<const duckdb::idx_t> types) {
  const auto it = absl::c_find_if(procs, [&](const Proc& proc) {
    return absl::c_equal(proc.Types(), types);
  });
  return it == procs.end() ? nullptr : &*it;
}

bool ProcIsVisible(const Session& session, const Proc& proc) {
  const auto types = LogicalTypes(session, proc.Types());
  const auto procs =
    FindProcs(session, duckdb::QualifiedName{proc.name}, &types);
  const auto* first = FindSignature(procs, proc.Types());
  return first && first->oid == proc.oid;
}

bool IsOnlyProc(const Session& session, const Proc& proc) {
  const auto procs =
    FindProcs(session, duckdb::QualifiedName{proc.name}, nullptr);
  return procs.size() == 1 && procs.front().oid == proc.oid;
}

template<typename Name>
std::string Signature(std::string_view name, const Proc& proc,
                      const Name& type_name) {
  return absl::StrCat(name, "(",
                      absl::StrJoin(proc.Types(), ",",
                                    [&](std::string* out, duckdb::idx_t type) {
                                      out->append(AsView(type_name(type)));
                                    }),
                      ")");
}

OutText ProcOut(const Session& session, uint64_t oid, bool signature) {
  const auto proc = FindProc(session, oid);
  if (!proc) {
    return absl::StrCat(oid);
  }
  auto name =
    (signature ? ProcIsVisible(session, *proc) : IsOnlyProc(session, *proc))
      ? OutName(proc->name)
      : OutText{QualifiedOutName(session, proc->schema, proc->name)};
  if (!signature) {
    return name;
  }
  return Signature(AsView(name), *proc, [&](duckdb::idx_t type) {
    return FormatType(session, type, false);
  });
}

std::optional<uint64_t> ProcIn(const Session& session, std::string_view text,
                               irs::pg::SqlErrorData* soft_error) {
  const auto name = ParseName(text, soft_error);
  if (!name) {
    return std::nullopt;
  }
  const auto procs = FindProcs(session, *name, nullptr);
  if (procs.empty()) {
    return Miss(soft_error, SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                                           ERR_MSG("function \"", text,
                                                   "\" does not exist")));
  }
  if (procs.size() > 1) {
    return Miss(
      soft_error,
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_AMBIGUOUS_FUNCTION),
                     ERR_MSG("more than one function named \"", text, "\"")));
  }
  return procs.front().oid;
}

struct WrittenSignature {
  duckdb::QualifiedName name;
  std::vector<duckdb::idx_t> types;
};

std::optional<WrittenSignature> ParseSignature(
  const Session& session, std::string_view text, bool allow_none,
  irs::pg::SqlErrorData* soft_error) {
  const auto malformed = [&](std::string_view message) {
    return Miss(soft_error,
                SQL_ERROR_DATA(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                               ERR_MSG(message)));
  };
  bool quoted = false;
  size_t open = 0;
  for (; open < text.size(); ++open) {
    if (text[open] == '"') {
      quoted = !quoted;
    } else if (text[open] == '(' && !quoted) {
      break;
    }
  }
  if (open == text.size()) {
    return malformed("expected a left parenthesis");
  }
  auto name = ParseName(text.substr(0, open), soft_error);
  if (!name) {
    return std::nullopt;
  }
  auto rest = absl::StripTrailingAsciiWhitespace(text.substr(open + 1));
  if (!absl::ConsumeSuffix(&rest, ")")) {
    return malformed("expected a right parenthesis");
  }
  std::vector<duckdb::idx_t> types;
  size_t pos = 0;
  bool had_comma = false;
  while (true) {
    while (pos < rest.size() && absl::ascii_isspace(rest[pos])) {
      ++pos;
    }
    if (pos == rest.size()) {
      if (had_comma) {
        return malformed("expected a type name");
      }
      break;
    }
    const auto start = pos;
    int depth = 0;
    for (; pos < rest.size(); ++pos) {
      const char c = rest[pos];
      if (c == '"') {
        quoted = !quoted;
      } else if (c == ',' && !quoted && depth == 0) {
        break;
      } else if (!quoted && (c == '(' || c == '[')) {
        ++depth;
      } else if (!quoted && (c == ')' || c == ']')) {
        --depth;
      }
    }
    if (quoted || depth != 0) {
      return malformed("improper type name");
    }
    const auto type_name =
      absl::StripTrailingAsciiWhitespace(rest.substr(start, pos - start));
    had_comma = pos < rest.size();
    if (had_comma) {
      ++pos;
    }
    if (types.size() >= kMaxFunctionArgs) {
      return malformed("too many arguments");
    }
    if (allow_none && absl::EqualsIgnoreCase(type_name, "none")) {
      types.emplace_back(0);
      continue;
    }
    const auto type = ResolveType(session, type_name, soft_error);
    if (!type) {
      return std::nullopt;
    }
    types.emplace_back(type->oid);
  }
  return WrittenSignature{.name = std::move(*name), .types = std::move(types)};
}

std::optional<uint64_t> ProcedureIn(const Session& session,
                                    std::string_view text,
                                    irs::pg::SqlErrorData* soft_error) {
  const auto signature = ParseSignature(session, text, false, soft_error);
  if (!signature) {
    return std::nullopt;
  }
  const auto types = LogicalTypes(session, signature->types);
  const auto procs = FindProcs(session, signature->name, &types);
  SDB_PARK_ONCE_ON_FAILURE("pause_procedure_in_after_find");
  if (const auto* proc = FindSignature(procs, signature->types)) {
    return proc->oid;
  }
  return Miss(soft_error, SQL_ERROR_DATA(
                            ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                            ERR_MSG("function \"", text, "\" does not exist")));
}

std::optional<uint64_t> OperIn(std::string_view text,
                               irs::pg::SqlErrorData* soft_error) {
  const auto name = ParseName(text, soft_error);
  if (!name) {
    return std::nullopt;
  }
  return Miss(soft_error, SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                                         ERR_MSG("operator does not exist: ",
                                                 Joined(*name))));
}

std::optional<uint64_t> OperatorIn(const Session& session,
                                   std::string_view text,
                                   irs::pg::SqlErrorData* soft_error) {
  const auto signature = ParseSignature(session, text, true, soft_error);
  if (!signature) {
    return std::nullopt;
  }
  if (signature->types.size() == 1) {
    return Miss(
      soft_error,
      SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_UNDEFINED_PARAMETER), ERR_MSG("missing argument"),
        ERR_HINT(
          "Use NONE to denote the missing argument of a unary operator.")));
  }
  if (signature->types.size() != 2) {
    return Miss(soft_error,
                SQL_ERROR_DATA(ERR_CODE(ERRCODE_TOO_MANY_ARGUMENTS),
                               ERR_MSG("too many arguments"),
                               ERR_HINT("Provide two argument types for "
                                        "operator.")));
  }
  return Miss(soft_error,
              SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                             ERR_MSG("operator does not exist: ", text)));
}

std::optional<uint64_t> CollationIn(std::string_view text,
                                    irs::pg::SqlErrorData* soft_error) {
  const auto name = ParseName(text, soft_error);
  if (!name) {
    return std::nullopt;
  }
  if (!name->temporary &&
      (name->schema.empty() ||
       name->schema == irs::StaticStrings::kPgCatalogSchema)) {
    const auto collations = BuiltinCollations();
    const auto it =
      absl::c_find_if(collations, [&](const BuiltinCollation& collation) {
        return name->name == collation.name;
      });
    if (it != collations.end()) {
      return static_cast<uint64_t>(it->oid);
    }
  }
  return Miss(
    soft_error,
    SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                   ERR_MSG("collation \"", Joined(*name),
                           "\" for encoding \"UTF8\" does not exist")));
}

OutText CollationOut(uint64_t oid) {
  if (const auto* collation = FindBuiltinCollation(static_cast<int64_t>(oid))) {
    return OutName(collation->name);
  }
  return absl::StrCat(oid);
}

std::optional<uint64_t> ConfigIn(std::string_view text,
                                 irs::pg::SqlErrorData* soft_error) {
  const auto name = ParseName(text, soft_error);
  if (!name) {
    return std::nullopt;
  }
  return Miss(soft_error, SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                                         ERR_MSG("text search configuration \"",
                                                 Joined(*name),
                                                 "\" does not exist")));
}

std::optional<uint64_t> DictionaryIn(const Session& session,
                                     std::string_view text,
                                     irs::pg::SqlErrorData* soft_error) {
  const auto name = ParseName(text, soft_error);
  if (!name) {
    return std::nullopt;
  }
  const catalog::Asked asked{.name = *name};
  const auto* found = soft_error
                        ? session.lookup.Find(NameSet::Dictionaries, asked)
                        : &session.lookup.Get(NameSet::Dictionaries, asked);
  if (found) {
    return found->header.oid;
  }
  return Miss(soft_error, SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                                         ERR_MSG("text search dictionary \"",
                                                 Joined(*name),
                                                 "\" does not exist")));
}

OutText DictionaryOut(const Session& session, uint64_t oid) {
  const auto* dictionary = FindShown(session, oid, Kind::Dictionary);
  if (!dictionary) {
    return absl::StrCat(oid);
  }
  const auto& header = dictionary->header;
  return ShortestName(session, header.parent, NameSet::Dictionaries,
                      header.name);
}

std::optional<uint64_t> RoleIn(const Session& session, std::string_view text,
                               irs::pg::SqlErrorData* soft_error) {
  const auto parts = duckdb::QualifiedName::SplitParts(text);
  if (!parts || parts->size() != 1) {
    return Miss(soft_error, SQL_ERROR_DATA(ERR_CODE(ERRCODE_INVALID_NAME),
                                           ERR_MSG("invalid name syntax")));
  }
  if (const auto* role = FindRole(session.View(), parts->front())) {
    return role->header.oid;
  }
  return Miss(soft_error,
              SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                             ERR_MSG("role \"", Joined(*parts),
                                     "\" does not exist")));
}

OutText RoleOut(const Session& session, uint64_t oid) {
  const auto* role = FindShown(session, oid, Kind::Role);
  return role ? OutName(role->header.name) : OutText{absl::StrCat(oid)};
}

std::optional<uint64_t> NamespaceIn(const Session& session,
                                    std::string_view text,
                                    irs::pg::SqlErrorData* soft_error) {
  auto parts = ParseParts(text, soft_error);
  if (!parts) {
    return std::nullopt;
  }
  const auto name = duckdb::QualifiedName::SchemaFromParts(std::move(*parts));
  const catalog::Asked asked{.name = name};
  const auto* found = soft_error
                        ? session.lookup.Find(NameSet::Schemas, asked)
                        : &session.lookup.Get(NameSet::Schemas, asked);
  if (!found) {
    return Miss(soft_error, SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                                           ERR_MSG("schema \"", Joined(name),
                                                   "\" does not exist")));
  }
  if (found->header.oid == 0) {
    return MissOfServer(soft_error, "schema", name);
  }
  return found->header.oid;
}

OutText NamespaceOut(const Session& session, uint64_t oid) {
  const auto* schema = FindShown(session, oid, Kind::Schema);
  if (!schema) {
    return absl::StrCat(oid);
  }
  return catalog::Printer{session.View(), session.lookup.Scope().place}.Name(
    *schema);
}

bool IsNumericOid(std::string_view text) {
  return !text.empty() && absl::c_all_of(text, absl::ascii_isdigit);
}

std::optional<uint64_t> ParseOid(std::string_view text,
                                 irs::pg::SqlErrorData* soft_error) {
  uint64_t oid = 0;
  const auto* end = text.data() + text.size();
  const auto parsed = fast_float::from_chars(
    text.data(), end, oid, text.size() > 1 && text.front() == '0' ? 8 : 10);
  if (parsed.ec == std::errc::result_out_of_range ||
      oid > std::numeric_limits<Oid>::max()) {
    return Miss(soft_error,
                SQL_ERROR_DATA(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                               ERR_MSG("value \"", text,
                                       "\" is out of range for type oid")));
  }
  if (parsed.ptr != end) {
    return Miss(soft_error,
                SQL_ERROR_DATA(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                               ERR_MSG("invalid input syntax for type oid: \"",
                                       text, "\"")));
  }
  return oid;
}

std::string IntervalTypmodOut(int32_t typmod) {
  std::string out;
  if (const auto* range = FindIntervalRange(typmod)) {
    out = absl::StrCat(" ", range->fields);
  }
  if (const auto precision = typmod & kIntervalFullPrecision;
      precision != kIntervalFullPrecision) {
    absl::StrAppend(&out, "(", precision, ")");
  }
  return out;
}

constexpr std::array kTypmodlessTypes{
  irs::pg::kBool,   irs::pg::kInt2,   irs::pg::kInt4, irs::pg::kInt8,
  irs::pg::kFloat4, irs::pg::kFloat8, irs::pg::kJson};

OutText RegText(const Session& session, RegKind kind, uint64_t oid) {
  switch (kind) {
    case RegKind::Proc:
      return ProcOut(session, oid, false);
    case RegKind::Procedure:
      return ProcOut(session, oid, true);
    case RegKind::Oper:
    case RegKind::Operator:
    case RegKind::Config:
      return absl::StrCat(oid);
    case RegKind::Class:
      return ClassOut(session, oid);
    case RegKind::Type:
      return FormatType(session, oid, false);
    case RegKind::Collation:
      return CollationOut(oid);
    case RegKind::Dictionary:
      return DictionaryOut(session, oid);
    case RegKind::Role:
      return RoleOut(session, oid);
    case RegKind::Namespace:
      return NamespaceOut(session, oid);
  }
}

IRS_NO_INLINE std::string_view CacheRegOut(const Session& session, RegKind kind,
                                           uint64_t oid, uint64_t key,
                                           RegOutRecent& recent) {
  if (session.reg_out.size() >= kRegOutLimit) {
    session.reg_out.clear();
    session.reg_out_texts.clear();
    session.reg_out_recent = {};
  }
  const auto tag = std::to_underlying(kind);
  const auto [it, inserted] = session.reg_out.try_emplace({tag, oid});
  if (inserted) {
    auto text = RegText(session, kind, oid);
    auto* built = std::get_if<std::string>(&text);
    it->second = built ? session.reg_out_texts.emplace_back(std::move(*built))
                       : *std::get_if<std::string_view>(&text);
  }
  recent = {.key = key, .text = it->second};
  return it->second;
}

}  // namespace

std::string QualifiedOutName(const Session& session, Oid schema,
                             std::string_view name) {
  const auto& view = session.View();
  const catalog::Printer printer{view, session.lookup.Scope().place};
  return absl::StrCat(printer.Name(view.Get(schema)), ".",
                      AsView(OutName(name)));
}

std::string TypeIdentity(const Session& session, uint64_t oid) {
  return std::string{AsView(FormatType(session, oid, true))};
}

std::string ProcIdentity(const Session& session, uint64_t oid) {
  const auto proc = FindProc(session, oid);
  SDB_ASSERT(proc);
  return Signature(
    QualifiedOutName(session, proc->schema, proc->name), *proc,
    [&](duckdb::idx_t type) { return FormatType(session, type, true); });
}

OutText FormatTypeOut(const Session& session, uint64_t oid,
                      std::optional<int32_t> typmod) {
  if (oid == kInvalidOid) {
    return std::string_view{"-"};
  }
  const bool has_typmod = typmod && *typmod >= 0;
  const auto* builtin = FindBuiltinType(static_cast<int64_t>(oid));
  if (!builtin) {
    const auto type = FindOwnType(session, oid);
    if (!type.object) {
      return std::string_view{"???"};
    }
    return has_typmod ? OwnTypeName(session, type, typmod, false)
                      : OutText{RegOut(session, RegKind::Type, oid)};
  }
  if (builtin->IsArray()) {
    return absl::StrCat(
      AsView(
        FormatTypeOut(session, static_cast<uint64_t>(builtin->elem), typmod)),
      "[]");
  }
  if (!has_typmod) {
    return typmod && (builtin->oid == kBit || builtin->oid == kBpchar)
             ? BuiltinTypeName(session, *builtin, false)
             : OutText{RegOut(session, RegKind::Type, oid)};
  }
  const auto sql = irs::pg::SqlTypeName(builtin->oid);
  switch (builtin->oid) {
    case kBit:
    case kVarbit:
      return absl::StrCat(sql, "(", *typmod, ")");
    case kBpchar:
    case kVarchar:
      if (*typmod <= kVarHdrSz) {
        return sql;
      }
      return absl::StrCat(sql, "(", *typmod - kVarHdrSz, ")");
    case kNumeric:
      if (*typmod < kVarHdrSz) {
        return sql;
      }
      return absl::StrCat(sql, "(", irs::pg::NumericTypmodPrecision(*typmod),
                          ",", irs::pg::NumericTypmodScale(*typmod), ")");
    case kTime:
    case kTimetz:
    case kTimestamp:
    case kTimestamptz: {
      const auto space = sql.find(' ');
      return absl::StrCat(sql.substr(0, space), "(", *typmod, ")",
                          sql.substr(space));
    }
    case kInterval:
      return absl::StrCat(sql, IntervalTypmodOut(*typmod));
  }
  const auto name = RegOut(session, RegKind::Type, oid);
  return absl::c_linear_search(kTypmodlessTypes, builtin->oid)
           ? OutText{name}
           : OutText{absl::StrCat(name, "(", *typmod, ")")};
}

std::string_view RegOut(const Session& session, RegKind kind, uint64_t oid) {
  if (oid == kInvalidOid) {
    return kind == RegKind::Oper || kind == RegKind::Operator ? "0" : "-";
  }
  const auto key = oid ^ (uint64_t{std::to_underlying(kind)} << 56);
  auto& recent =
    session.reg_out_recent[(key * uint64_t{0x9E3779B97F4A7C15}) >> 58];
  if (recent.key == key) {
    return recent.text;
  }
  return CacheRegOut(session, kind, oid, key, recent);
}

std::optional<uint64_t> RegIn(const Session& session, RegKind kind,
                              std::string_view text,
                              irs::pg::SqlErrorData* soft_error) {
  if (text == "-" && kind != RegKind::Oper && kind != RegKind::Operator) {
    return kInvalidOid;
  }
  if (IsNumericOid(text)) {
    return ParseOid(text, soft_error);
  }
  switch (kind) {
    case RegKind::Proc:
      return ProcIn(session, text, soft_error);
    case RegKind::Procedure:
      return ProcedureIn(session, text, soft_error);
    case RegKind::Oper:
      return OperIn(text, soft_error);
    case RegKind::Operator:
      return OperatorIn(session, text, soft_error);
    case RegKind::Class:
      return ClassIn(session, text, soft_error);
    case RegKind::Type:
      if (const auto type = ResolveType(session, text, soft_error)) {
        return type->oid;
      }
      return std::nullopt;
    case RegKind::Collation:
      return CollationIn(text, soft_error);
    case RegKind::Config:
      return ConfigIn(text, soft_error);
    case RegKind::Dictionary:
      return DictionaryIn(session, text, soft_error);
    case RegKind::Role:
      return RoleIn(session, text, soft_error);
    case RegKind::Namespace:
      return NamespaceIn(session, text, soft_error);
  }
}

bool TypeExists(const Session& session, uint64_t oid) {
  return FindBuiltinType(static_cast<int64_t>(oid)) ||
         FindOwnType(session, oid).object;
}

std::optional<bool> RelationIsVisible(const Session& session, uint64_t oid) {
  const auto relation = FindRelation(session, oid);
  if (!relation) {
    return std::nullopt;
  }
  const auto& object = *relation.object;
  return session.lookup.LeadsTo(
    session.View().SchemaOf(object), NameSet::Relations,
    relation.key ? relation.key->name : object.header.name);
}

std::optional<bool> TypeIsVisible(const Session& session, uint64_t oid) {
  if (const auto* builtin = FindBuiltinType(static_cast<int64_t>(oid))) {
    return session.lookup.LeadsTo(static_cast<Oid>(builtin->nsp),
                                  NameSet::Types, builtin->name);
  }
  const auto type = FindOwnType(session, oid);
  if (!type.object) {
    return std::nullopt;
  }
  return session.lookup.LeadsTo(session.View().SchemaOf(*type.object),
                                NameSet::Types, type.object->header.name);
}

std::optional<bool> FunctionIsVisible(const Session& session, uint64_t oid) {
  const auto proc = FindProc(session, oid);
  return proc ? std::optional{ProcIsVisible(session, *proc)} : std::nullopt;
}

std::optional<bool> CollationIsVisible(const Session&, uint64_t oid) {
  const auto* collation = FindBuiltinCollation(static_cast<int64_t>(oid));
  if (!collation) {
    return std::nullopt;
  }
  const auto collations = BuiltinCollations();
  return absl::c_find_if(collations, [&](const BuiltinCollation& other) {
           return other.name == collation->name;
         })->oid == collation->oid;
}

std::optional<bool> DictionaryIsVisible(const Session& session, uint64_t oid) {
  const auto* dictionary = FindShown(session, oid, Kind::Dictionary);
  if (!dictionary) {
    return std::nullopt;
  }
  const auto& header = dictionary->header;
  return session.lookup.LeadsTo(header.parent, NameSet::Dictionaries,
                                header.name);
}

namespace {

template<RegKind Kind>
void ToRegFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                   duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  irs::pg::SqlErrorData error;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int64_t>(
    args.data[0], result, args.size(),
    [&](duckdb::string_t text) -> std::optional<int64_t> {
      const auto oid = RegIn(session, Kind, text.AsView(), &error);
      if (!oid) {
        return std::nullopt;
      }
      return static_cast<int64_t>(*oid);
    });
}

void ToRegtypmodFunction(duckdb::DataChunk& args,
                         duckdb::ExpressionState& state,
                         duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  irs::pg::SqlErrorData error;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int32_t>(
    args.data[0], result, args.size(),
    [&](duckdb::string_t text) -> std::optional<int32_t> {
      const auto type = ResolveType(session, text.AsView(), &error);
      if (!type) {
        return std::nullopt;
      }
      return type->typmod;
    });
}

struct ToReg {
  std::string_view name;
  duckdb::LogicalType type;
  duckdb::scalar_function_t function;
};

}  // namespace

void RegisterRegprocFunctions(duckdb::BuiltinFunctions& loader) {
  for (const auto& [name, type, function] : {
         ToReg{"to_regproc", irs::pg::REGPROC(), ToRegFunction<RegKind::Proc>},
         ToReg{"to_regprocedure", irs::pg::REGPROCEDURE(),
               ToRegFunction<RegKind::Procedure>},
         ToReg{"to_regoper", irs::pg::REGOPER(), ToRegFunction<RegKind::Oper>},
         ToReg{"to_regoperator", irs::pg::REGOPERATOR(),
               ToRegFunction<RegKind::Operator>},
         ToReg{"to_regclass", irs::pg::REGCLASS(),
               ToRegFunction<RegKind::Class>},
         ToReg{"to_regtype", irs::pg::REGTYPE(), ToRegFunction<RegKind::Type>},
         ToReg{"to_regcollation", irs::pg::REGCOLLATION(),
               ToRegFunction<RegKind::Collation>},
         ToReg{"to_regrole", irs::pg::REGROLE(), ToRegFunction<RegKind::Role>},
         ToReg{"to_regnamespace", irs::pg::REGNAMESPACE(),
               ToRegFunction<RegKind::Namespace>},
         ToReg{"to_regtypemod", duckdb::LogicalType::INTEGER,
               ToRegtypmodFunction},
       }) {
    duckdb::ScalarFunction scalar{
      {duckdb::LogicalType::VARCHAR}, type, function};
    scalar.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
    scalar.SetFallible();
    RegisterScalar(loader, name,
                   duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY,
                   InitSession, {scalar});
  }
}

}  // namespace sdb::pg
