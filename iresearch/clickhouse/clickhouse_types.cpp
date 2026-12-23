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

#include "iresearch/clickhouse/clickhouse_types.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include "common/xxhash.h"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/database_connector/query/query_writer.hpp"

namespace duckdb {
namespace {

constexpr int64_t kDate32Min = -25567;
constexpr int64_t kDate32Max = 120529;
constexpr std::string_view kChangedColumn = "changed column ";

struct SimpleType {
  std::string_view name;
  LogicalTypeId type;
  std::string_view wire;
  ClickHouseTime time = ClickHouseTime::None;
};

constexpr SimpleType kSimpleTypes[] = {
  {"UInt8", LogicalTypeId::UTINYINT},
  {"UInt16", LogicalTypeId::USMALLINT},
  {"UInt32", LogicalTypeId::UINTEGER},
  {"UInt64", LogicalTypeId::UBIGINT},
  {"Int8", LogicalTypeId::TINYINT},
  {"Int16", LogicalTypeId::SMALLINT},
  {"Int32", LogicalTypeId::INTEGER},
  {"Int64", LogicalTypeId::BIGINT},
  {"Int128", LogicalTypeId::HUGEINT, "String"},
  {"UInt128", LogicalTypeId::UHUGEINT, "String"},
  {"Float32", LogicalTypeId::FLOAT},
  {"Float64", LogicalTypeId::DOUBLE},
  {"Bool", LogicalTypeId::BOOLEAN},
  {"String", LogicalTypeId::VARCHAR},
  {"Date", LogicalTypeId::DATE, "Date32", ClickHouseTime::Date},
  {"Date32", LogicalTypeId::DATE, "", ClickHouseTime::Date32},
  {"DateTime", LogicalTypeId::TIMESTAMP, "DateTime64(6)",
   ClickHouseTime::DateTime},
  {"UUID", LogicalTypeId::UUID, "String"},
  {"IPv4", LogicalTypeId::VARCHAR, "String"},
  {"IPv6", LogicalTypeId::VARCHAR, "String"},
  {"Nothing", LogicalTypeId::VARCHAR, "String"},
};

struct Unsupported {};

class TypeParser {
 public:
  explicit TypeParser(std::string_view text) : _text{text} {}

  ClickHouseType Parse() {
    auto result = Type();
    if (Skip() != _text.size()) {
      throw Unsupported{};
    }
    return result;
  }

 private:
  size_t Skip() {
    while (_pos < _text.size() && absl::ascii_isspace(_text[_pos])) {
      ++_pos;
    }
    return _pos;
  }

  bool Consume(char c) {
    if (Skip() < _text.size() && _text[_pos] == c) {
      ++_pos;
      return true;
    }
    return false;
  }

  void Expect(char c) {
    if (!Consume(c)) {
      throw Unsupported{};
    }
  }

  std::string_view Word() {
    const auto start = Skip();
    if (_pos < _text.size() && _text[_pos] == '`') {
      for (++_pos; _pos < _text.size() && _text[_pos] != '`'; ++_pos) {
        _pos += _text[_pos] == '\\' ? 1 : 0;
      }
      Expect('`');
    } else {
      while (_pos < _text.size() &&
             (absl::ascii_isalnum(_text[_pos]) || _text[_pos] == '_')) {
        ++_pos;
      }
    }
    if (_pos == start) {
      throw Unsupported{};
    }
    return _text.substr(start, _pos - start);
  }

  std::string_view Literal() {
    const auto start = Skip();
    Expect('\'');
    for (; _pos < _text.size() && _text[_pos] != '\''; ++_pos) {
      _pos += _text[_pos] == '\\' ? 1 : 0;
    }
    Expect('\'');
    return _text.substr(start, _pos - start);
  }

  static std::string Unescape(std::string_view quoted) {
    std::string result;
    for (size_t i = 1; i + 1 < quoted.size(); ++i) {
      if (quoted[i] != '\\') {
        result += quoted[i];
        continue;
      }
      switch (const char c = quoted[++i]) {
        case 'b':
          result += '\b';
          break;
        case 'f':
          result += '\f';
          break;
        case 'n':
          result += '\n';
          break;
        case 'r':
          result += '\r';
          break;
        case 't':
          result += '\t';
          break;
        case '0':
          result += '\0';
          break;
        default:
          result += c;
      }
    }
    return result;
  }

  int64_t Number() {
    const auto start = Skip();
    Consume('-');
    while (_pos < _text.size() && absl::ascii_isdigit(_text[_pos])) {
      ++_pos;
    }
    int64_t value = 0;
    if (!absl::SimpleAtoi(_text.substr(start, _pos - start), &value)) {
      throw Unsupported{};
    }
    return value;
  }

  ClickHouseType Child(std::string_view& source) {
    const auto start = Skip();
    auto result = Type();
    source = _text.substr(start, _pos - start);
    return result;
  }

  static std::string_view Wire(const ClickHouseType& type,
                               std::string_view source) {
    return type.wire.empty() ? source : std::string_view{type.wire};
  }

  ClickHouseType Simple(std::string_view name) {
    const auto* simple = absl::c_find_if(
      kSimpleTypes, [&](const SimpleType& type) { return type.name == name; });
    if (simple == std::end(kSimpleTypes)) {
      throw Unsupported{};
    }
    return {.type = LogicalType{simple->type},
            .wire = std::string{simple->wire},
            .time = simple->time};
  }

  ClickHouseType Tuple() {
    ClickHouseType result;
    child_list_t<LogicalType> fields;
    std::string wire;
    bool changed = false;
    do {
      const auto start = Skip();
      std::string_view name = Word();
      if (Skip() == _text.size() || _text[_pos] == ',' || _text[_pos] == ')' ||
          _text[_pos] == '(') {
        _pos = start;
        name = {};
      }
      std::string_view source;
      auto child = Child(source);
      changed |= !child.wire.empty();
      absl::StrAppend(&wire, fields.empty() ? "" : ", ", name,
                      name.empty() ? "" : " ", Wire(child, source));
      auto field = name.empty()            ? std::to_string(fields.size() + 1)
                   : name.starts_with('`') ? Unescape(name)
                                           : std::string{name};
      fields.emplace_back(Identifier{std::move(field)}, child.type);
      result.children.push_back(std::move(child));
    } while (Consume(','));
    result.type = LogicalType::STRUCT(std::move(fields));
    if (changed) {
      result.wire = absl::StrCat("Tuple(", wire, ")");
    }
    return result;
  }

  ClickHouseType Type() {
    const auto name = Word();
    if (!Consume('(')) {
      return Simple(name);
    }
    ClickHouseType result;
    std::string_view source;
    if (name == "Nullable") {
      result = Child(source);
      if (!result.wire.empty()) {
        result.wire = absl::StrCat("Nullable(", result.wire, ")");
      }
    } else if (name == "LowCardinality") {
      result = Child(source);
      if (result.wire.empty() && (result.type.id() == LogicalTypeId::BOOLEAN ||
                                  result.time == ClickHouseTime::Date32)) {
        result.wire = source;
      }
    } else if (name == "Array") {
      auto child = Child(source);
      result.type = LogicalType::LIST(child.type);
      if (!child.wire.empty()) {
        result.wire = absl::StrCat("Array(", child.wire, ")");
      }
      result.children.push_back(std::move(child));
    } else if (name == "Map") {
      auto key = Child(source);
      Expect(',');
      std::string_view value_source;
      auto value = Child(value_source);
      result.type = LogicalType::MAP(key.type, value.type);
      if (!key.wire.empty() || !value.wire.empty()) {
        result.wire = absl::StrCat("Map(", Wire(key, source), ", ",
                                   Wire(value, value_source), ")");
      }
      result.children.push_back(std::move(key));
      result.children.push_back(std::move(value));
    } else if (name == "Tuple") {
      result = Tuple();
    } else if (name == "Decimal") {
      const auto width = Number();
      Expect(',');
      const auto scale = Number();
      if (width > Decimal::MAX_WIDTH_DECIMAL) {
        throw Unsupported{};
      }
      result.type = LogicalType::DECIMAL(static_cast<uint8_t>(width),
                                         static_cast<uint8_t>(scale));
    } else if (name == "DateTime64") {
      const auto precision = Number();
      const auto zone = Consume(',') ? Literal() : std::string_view{};
      result.type = LogicalType::TIMESTAMP;
      result.time = ClickHouseTime::DateTime64;
      if (precision != 6) {
        result.wire =
          absl::StrCat("DateTime64(6", zone.empty() ? "" : ", ", zone, ")");
      }
    } else if (name == "DateTime") {
      result.type = LogicalType::TIMESTAMP;
      result.time = ClickHouseTime::DateTime;
      result.wire = absl::StrCat("DateTime64(6, ", Literal(), ")");
    } else if (name == "FixedString") {
      Number();
      result.type = LogicalType::VARCHAR;
      result.wire = "String";
    } else if (name == "Enum8" || name == "Enum16") {
      std::vector<std::pair<int16_t, std::string>> entries;
      do {
        auto label = Unescape(Literal());
        Expect('=');
        entries.emplace_back(static_cast<int16_t>(Number()), std::move(label));
      } while (Consume(','));
      result.type = LogicalType::VARCHAR;
      result.labels =
        std::make_shared<const ClickHouseEnum>(std::move(entries));
    } else {
      throw Unsupported{};
    }
    Expect(')');
    return result;
  }

  std::string_view _text;
  size_t _pos = 0;
};

bool IsCompound(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::MAP:
      return true;
    default:
      return false;
  }
}

bool Contains(std::string_view text, std::string_view part) {
  return text.find(part) != std::string_view::npos;
}

bool ChildNullable(const LogicalType& child) { return !IsCompound(child); }

int64_t Raw(date_t value) { return value.days; }
int64_t Raw(timestamp_t value) { return value.value; }
Value Show(date_t value) { return Value::DATE(value); }
Value Show(timestamp_t value) { return Value::TIMESTAMP(value); }

template<typename T>
void CheckValues(Vector& vector, idx_t count, int64_t low, int64_t high,
                 std::string_view clickhouse_type) {
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  const auto* values = UnifiedVectorFormat::GetData<T>(format);
  for (idx_t row = 0; row < count; ++row) {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      continue;
    }
    const auto value = values[index];
    if (!value.IsFinite() || Raw(value) < low || Raw(value) > high) {
      throw InvalidInputException(
        "%s value %s is outside the range of the ClickHouse %s type",
        vector.GetType().ToString(), Show(value).ToString(),
        std::string{clickhouse_type});
    }
  }
}

std::string Select(std::string column, const ClickHouseType& type) {
  switch (type.time) {
    case ClickHouseTime::Date:
    case ClickHouseTime::Date32:
      return absl::StrCat("toInt32(", column, ")");
    case ClickHouseTime::DateTime:
      return absl::StrCat("toInt64(", column, ") * 1000000");
    case ClickHouseTime::DateTime64:
      return absl::StrCat("toUnixTimestamp64Micro(", column, ")");
    case ClickHouseTime::None:
      break;
  }
  if (type.type.id() == LogicalTypeId::DECIMAL) {
    const auto width = DecimalType::GetWidth(type.type);
    return absl::StrCat("reinterpret(", column, ", '",
                        width <= Decimal::MAX_WIDTH_INT32   ? "Int32"
                        : width <= Decimal::MAX_WIDTH_INT64 ? "Int64"
                                                            : "Int128",
                        "')");
  }
  return type.wire.empty()
           ? column
           : absl::StrCat("CAST(", column, " AS ", type.wire, ")");
}

bool HasLabels(const ClickHouseType& type) {
  return type.labels || absl::c_any_of(type.children, HasLabels);
}

template<typename T>
void MapLabels(const ClickHouseEnum& labels, Vector& source, Vector& target,
               idx_t count) {
  UnifiedVectorFormat format;
  source.ToUnifiedFormat(format);
  const auto* values = UnifiedVectorFormat::GetData<T>(format);
  const auto* names = FlatVector::GetData<string_t>(labels.labels);
  auto* out = FlatVector::GetDataMutable<string_t>(target);
  auto& validity = FlatVector::ValidityMutable(target);
  for (idx_t row = 0; row < count; ++row) {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      validity.SetInvalid(row);
      continue;
    }
    const int16_t value = values[index];
    const auto it = absl::c_lower_bound(labels.values, value);
    out[row] = it != labels.values.end() && *it == value
                 ? names[it - labels.values.begin()]
                 : StringVector::AddString(target, absl::StrCat(value));
  }
  StringVector::AddHeapReference(target, labels.labels);
}

}  // namespace

std::optional<ClickHouseType> ParseClickHouseType(std::string_view text) {
  try {
    return TypeParser{text}.Parse();
  } catch (const Unsupported&) {
    return std::nullopt;
  }
}

ClickHouseEnum::ClickHouseEnum(
  std::vector<std::pair<int16_t, std::string>> entries)
  : labels{LogicalType::VARCHAR, std::max<idx_t>(entries.size(), 1)} {
  absl::c_sort(entries);
  auto* names = FlatVector::GetDataMutable<string_t>(labels);
  values.reserve(entries.size());
  for (idx_t i = 0; i < entries.size(); ++i) {
    values.push_back(entries[i].first);
    names[i] = StringVector::AddString(labels, entries[i].second);
  }
}

void ClickHouseColumns::Add(std::string name, std::string type,
                            bool binary_as_blob) {
  auto quoted = ClickHouseQuoteIdentifier(name);
  auto source = ParseClickHouseType(type);
  bool hidden = false;
  if (source) {
    types.push_back(binary_as_blob &&
                        (type == "String" || type.starts_with("FixedString("))
                      ? LogicalType::BLOB
                      : source->type);
    auto select = Select(quoted, *source);
    hidden = select != quoted || HasLabels(*source);
    selects.push_back(std::move(select));
  } else {
    types.push_back(LogicalType::VARCHAR);
    selects.push_back(absl::StrCat("toString(", quoted, ")"));
  }
  parsed.push_back(std::move(source));
  names.push_back(std::move(name));
  clickhouse_types.push_back(std::move(type));
  const auto column = type_checks.size();
  type_checks.push_back(hidden ? absl::StrCat(TypeDiffers(column), ", '",
                                              kChangedColumn, column, "', ")
                               : std::string{});
}

bool ClickHouseColumns::PushdownUnsafe(idx_t column) const {
  return !parsed[column] ||
         ClickHouseComparisonUnsafe(types[column], clickhouse_types[column]);
}

std::string ClickHouseColumns::TypeDiffers(idx_t column) const {
  const std::string_view name = clickhouse_types[column];
  auto actual =
    absl::StrCat("toTypeName(", ClickHouseQuoteIdentifier(names[column]), ")");
  auto expected = ClickHouseStringLiteral(name);
  if (Contains(name, "Tuple(")) {
    expected =
      absl::StrCat("toTypeName(defaultValueOfTypeName(", expected, "))");
  } else if (parsed[column] && HasLabels(*parsed[column])) {
    actual = absl::StrCat("xxHash64(", actual, ")");
    expected = absl::StrCat(duckdb_zstd::XXH64(name.data(), name.size(), 0));
  }
  return absl::StrCat(actual, " != ", expected);
}

bool ClickHouseTypeChanged(std::string_view error, idx_t column) {
  return Contains(
    error, absl::StrCat("Cannot parse string '", kChangedColumn, column, "'"));
}

void ClickHouseConvert(ClientContext& context, const ClickHouseType* type,
                       Vector& source, Vector& target, idx_t count) {
  if (source.GetType() == target.GetType()) {
    target.Reference(source);
    return;
  }
  if (!type || !HasLabels(*type)) {
    VectorOperations::Cast(context, source, target, count);
    return;
  }
  if (type->labels) {
    if (source.GetType().id() == LogicalTypeId::TINYINT) {
      MapLabels<int8_t>(*type->labels, source, target, count);
    } else {
      MapLabels<int16_t>(*type->labels, source, target, count);
    }
    return;
  }
  source.Flatten();
  FlatVector::SetValidity(target, FlatVector::Validity(source));
  switch (target.GetType().id()) {
    case LogicalTypeId::LIST:
    case LogicalTypeId::MAP: {
      std::copy_n(FlatVector::GetData<list_entry_t>(source), count,
                  FlatVector::GetDataMutable<list_entry_t>(target));
      const auto size = ListVector::GetListSize(source);
      ListVector::Reserve(target, size);
      auto& from = ListVector::GetChildMutable(source);
      auto& to = ListVector::GetChildMutable(target);
      if (target.GetType().id() == LogicalTypeId::LIST) {
        ClickHouseConvert(context, &type->children[0], from, to, size);
      } else {
        from.Flatten();
        FlatVector::SetValidity(to, FlatVector::Validity(from));
        for (idx_t i = 0; i < 2; ++i) {
          ClickHouseConvert(context, &type->children[i],
                            StructVector::GetEntries(from)[i],
                            StructVector::GetEntries(to)[i], size);
        }
      }
      ListVector::SetListSize(target, size);
      return;
    }
    case LogicalTypeId::STRUCT:
      for (idx_t i = 0; i < type->children.size(); ++i) {
        ClickHouseConvert(context, &type->children[i],
                          StructVector::GetEntries(source)[i],
                          StructVector::GetEntries(target)[i], count);
      }
      return;
    default:
      VectorOperations::Cast(context, source, target, count);
  }
}

LogicalType ClickHouseSendType(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::ENUM:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
      return LogicalType::VARCHAR;
    case LogicalTypeId::LIST:
      return LogicalType::LIST(
        ClickHouseSendType(ListType::GetChildType(type)));
    case LogicalTypeId::MAP:
      return LogicalType::MAP(ClickHouseSendType(MapType::KeyType(type)),
                              ClickHouseSendType(MapType::ValueType(type)));
    case LogicalTypeId::STRUCT: {
      child_list_t<LogicalType> fields;
      fields.reserve(StructType::GetChildTypes(type).size());
      for (const auto& [name, child] : StructType::GetChildTypes(type)) {
        fields.emplace_back(name, ClickHouseSendType(child));
      }
      return LogicalType::STRUCT(std::move(fields));
    }
    default:
      return type;
  }
}

void CheckClickHouseRange(const ClickHouseType& type, Vector& vector,
                          idx_t count) {
  switch (vector.GetType().id()) {
    case LogicalTypeId::LIST:
      if (type.children.size() == 1) {
        CheckClickHouseRange(type.children[0],
                             ListVector::GetChildMutable(vector),
                             ListVector::GetListSize(vector));
      }
      return;
    case LogicalTypeId::MAP:
      if (type.children.size() == 2) {
        const auto size = ListVector::GetListSize(vector);
        CheckClickHouseRange(type.children[0], MapVector::GetKeys(vector),
                             size);
        CheckClickHouseRange(type.children[1], MapVector::GetValues(vector),
                             size);
      }
      return;
    case LogicalTypeId::STRUCT: {
      auto& entries = StructVector::GetEntries(vector);
      for (idx_t i = 0; i < entries.size() && i < type.children.size(); ++i) {
        CheckClickHouseRange(type.children[i], entries[i], count);
      }
      return;
    }
    case LogicalTypeId::DATE:
      if (type.time == ClickHouseTime::Date) {
        CheckValues<date_t>(vector, count, 0, 65535, "Date");
      } else if (type.time == ClickHouseTime::Date32) {
        CheckValues<date_t>(vector, count, kDate32Min, kDate32Max, "Date32");
      }
      return;
    case LogicalTypeId::TIMESTAMP:
      if (type.time == ClickHouseTime::DateTime) {
        CheckValues<timestamp_t>(vector, count, 0,
                                 int64_t{4294967296} * 1000000 - 1, "DateTime");
      } else if (type.time == ClickHouseTime::DateTime64) {
        CheckValues<timestamp_t>(vector, count, int64_t{-2208988800} * 1000000,
                                 int64_t{10413792000} * 1000000 - 1,
                                 "DateTime64");
      }
      return;
    default:
      return;
  }
}

std::string ClickHouseQuoteIdentifier(std::string_view name) {
  const auto config = dbconnector::query::QueryWriter::CreateConfig(
    '`', dbconnector::query::QuoteEscapeStyle::BACKSLASH);
  return dbconnector::query::QueryWriter::WriteQuotedAndEscaped(
    config, std::string{name});
}

std::string ClickHouseStringLiteral(std::string_view value) {
  const auto config = dbconnector::query::QueryWriter::CreateConfig(
    '\'', dbconnector::query::QuoteEscapeStyle::BACKSLASH);
  return dbconnector::query::QueryWriter::WriteQuotedAndEscaped(
    config, std::string{value});
}

std::string ClickHouseValueLiteral(const Value& value) {
  if (value.IsNull()) {
    return "NULL";
  }
  switch (value.type().id()) {
    case LogicalTypeId::BOOLEAN:
      return value.GetValue<bool>() ? "1" : "0";
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
      return value.ToString();
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::BLOB: {
      const auto config = dbconnector::query::QueryWriter::CreateConfig(
        '\'', dbconnector::query::QuoteEscapeStyle::BACKSLASH, "unhex('", ")",
        dbconnector::query::Dialect::ClickHouse);
      return dbconnector::query::QueryWriter::WriteConstant(config, value);
    }
    case LogicalTypeId::DATE: {
      const auto days = value.GetValue<date_t>().days;
      if (days < kDate32Min || days > kDate32Max) {
        throw InvalidInputException(
          "DATE value %s is outside the range of the ClickHouse Date32 type",
          value.ToString());
      }
      return absl::StrCat("toDate32(", days, ")");
    }
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ: {
      const auto timestamp =
        value.DefaultCastAs(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
      if (!timestamp.IsFinite()) {
        throw InvalidInputException(
          "TIMESTAMP value %s is outside the range of the ClickHouse "
          "DateTime64 type",
          value.ToString());
      }
      return absl::StrCat("fromUnixTimestamp64Micro(", timestamp.value, ")");
    }
    case LogicalTypeId::UUID:
      return absl::StrCat("toUUID(", ClickHouseStringLiteral(value.ToString()),
                          ")");
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::MAP:
      throw NotImplementedException(
        "Cannot render a %s value as a ClickHouse literal",
        value.type().ToString());
    default:
      return ClickHouseStringLiteral(value.ToString());
  }
}

std::string LogicalTypeToClickHouseType(const LogicalType& type,
                                        bool nullable) {
  std::string base;
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      base = "Bool";
      break;
    case LogicalTypeId::TINYINT:
      base = "Int8";
      break;
    case LogicalTypeId::SMALLINT:
      base = "Int16";
      break;
    case LogicalTypeId::INTEGER:
      base = "Int32";
      break;
    case LogicalTypeId::BIGINT:
      base = "Int64";
      break;
    case LogicalTypeId::HUGEINT:
      base = "Int128";
      break;
    case LogicalTypeId::UTINYINT:
      base = "UInt8";
      break;
    case LogicalTypeId::USMALLINT:
      base = "UInt16";
      break;
    case LogicalTypeId::UINTEGER:
      base = "UInt32";
      break;
    case LogicalTypeId::UBIGINT:
      base = "UInt64";
      break;
    case LogicalTypeId::UHUGEINT:
      base = "UInt128";
      break;
    case LogicalTypeId::FLOAT:
      base = "Float32";
      break;
    case LogicalTypeId::DOUBLE:
      base = "Float64";
      break;
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
      base = "String";
      break;
    case LogicalTypeId::DATE:
      base = "Date32";
      break;
    case LogicalTypeId::TIMESTAMP_SEC:
      base = "DateTime64(0)";
      break;
    case LogicalTypeId::TIMESTAMP_MS:
      base = "DateTime64(3)";
      break;
    case LogicalTypeId::TIMESTAMP:
      base = "DateTime64(6)";
      break;
    case LogicalTypeId::TIMESTAMP_NS:
      base = "DateTime64(9)";
      break;
    case LogicalTypeId::UUID:
      base = "UUID";
      break;
    case LogicalTypeId::DECIMAL:
      base = absl::StrCat("Decimal(", DecimalType::GetWidth(type), ", ",
                          DecimalType::GetScale(type), ")");
      break;
    case LogicalTypeId::ENUM: {
      const auto size = EnumType::GetSize(type);
      base = size <= 127 ? "Enum8(" : "Enum16(";
      for (idx_t i = 0; i < size; ++i) {
        absl::StrAppend(
          &base, i == 0 ? "" : ", ",
          ClickHouseStringLiteral(EnumType::GetString(type, i).AsView()), " = ",
          i + 1);
      }
      base += ")";
      break;
    }
    case LogicalTypeId::LIST: {
      const auto& child = ListType::GetChildType(type);
      return absl::StrCat(
        "Array(", LogicalTypeToClickHouseType(child, ChildNullable(child)),
        ")");
    }
    case LogicalTypeId::STRUCT: {
      std::string result = "Tuple(";
      for (idx_t i = 0; i < StructType::GetChildCount(type); ++i) {
        const auto& field = StructType::GetChildType(type, i);
        absl::StrAppend(
          &result, i == 0 ? "" : ", ",
          ClickHouseQuoteIdentifier(
            StructType::GetChildName(type, i).GetIdentifierName()),
          " ", LogicalTypeToClickHouseType(field, ChildNullable(field)));
      }
      return result + ")";
    }
    case LogicalTypeId::MAP: {
      const auto& value = MapType::ValueType(type);
      return absl::StrCat(
        "Map(", LogicalTypeToClickHouseType(MapType::KeyType(type), false),
        ", ", LogicalTypeToClickHouseType(value, ChildNullable(value)), ")");
    }
    default:
      throw NotImplementedException(
        "Cannot map DuckDB type %s to a ClickHouse type", type.ToString());
  }
  return nullable ? absl::StrCat("Nullable(", base, ")") : base;
}

bool ClickHouseComparisonUnsafe(const LogicalType& type,
                                std::string_view clickhouse_type) {
  switch (type.id()) {
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::UUID:
      return true;
    default:
      break;
  }
  if (IsCompound(type) && (Contains(clickhouse_type, "Float32") ||
                           Contains(clickhouse_type, "Float64") ||
                           Contains(clickhouse_type, "UUID") ||
                           Contains(clickhouse_type, "Date"))) {
    return true;
  }
  return Contains(clickhouse_type, "Enum8(") ||
         Contains(clickhouse_type, "Enum16(") ||
         Contains(clickhouse_type, "IPv4") ||
         Contains(clickhouse_type, "IPv6") ||
         Contains(clickhouse_type, "JSON") ||
         Contains(clickhouse_type, "Variant(") ||
         Contains(clickhouse_type, "Dynamic");
}

}  // namespace duckdb
