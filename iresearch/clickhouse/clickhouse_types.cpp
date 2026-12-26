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
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <common/xxhash.h>

#include <algorithm>
#include <iresearch/clickhouse/clickhouse_dialect.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/decimal.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/map_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

namespace sdb::remote {
namespace {

using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::LogicalTypeId;
using duckdb::Vector;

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

class TypeParser {
 public:
  explicit TypeParser(std::string_view text) : _text{text} {}

  std::optional<ClickHouseType> Parse() {
    auto result = Type();
    return _failed || Skip() != _text.size() ? std::nullopt
                                             : std::optional{std::move(result)};
  }

 private:
  size_t Skip() {
    while (_pos < _text.size() && absl::ascii_isspace(_text[_pos])) {
      ++_pos;
    }
    return _pos;
  }

  bool At(char c) { return Skip() < _text.size() && _text[_pos] == c; }

  bool Consume(char c) {
    if (!At(c)) {
      return false;
    }
    ++_pos;
    return true;
  }

  bool Next() { return !_failed && Consume(','); }

  void Fail() {
    _failed = true;
    _pos = _text.size();
  }

  void Expect(char c) {
    if (!Consume(c)) {
      Fail();
    }
  }

  void SkipQuoted(char quote) {
    for (; _pos < _text.size() && _text[_pos] != quote; ++_pos) {
      _pos += _text[_pos] == '\\' ? 1 : 0;
    }
    _pos = std::min(_pos, _text.size());
    Expect(quote);
  }

  std::string_view Word() {
    const auto start = Skip();
    if (Consume('`')) {
      SkipQuoted('`');
    } else {
      while (_pos < _text.size() &&
             (absl::ascii_isalnum(_text[_pos]) || _text[_pos] == '_')) {
        ++_pos;
      }
    }
    if (_pos == start) {
      Fail();
    }
    return _failed ? std::string_view{} : _text.substr(start, _pos - start);
  }

  std::string_view Quoted() {
    const auto start = Skip();
    Expect('\'');
    SkipQuoted('\'');
    return _failed ? std::string_view{} : _text.substr(start, _pos - start);
  }

  static std::string Unescaped(std::string_view quoted) {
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
      Fail();
    }
    return value;
  }

  ClickHouseType Child(std::string_view& source) {
    const auto start = Skip();
    auto result = Type();
    source = _failed ? std::string_view{} : _text.substr(start, _pos - start);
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
      Fail();
      return {};
    }
    return {
      .type = LogicalType{simple->type},
      .wire = std::string{simple->wire},
      .time = simple->time,
    };
  }

  ClickHouseType Tuple() {
    ClickHouseType result;
    duckdb::child_list_t<LogicalType> fields;
    std::string wire;
    bool changed = false;
    do {
      const auto start = Skip();
      std::string_view name = Word();
      if (!_failed &&
          (Skip() == _text.size() || At(',') || At(')') || At('('))) {
        _pos = start;
        name = {};
      }
      std::string_view source;
      auto child = Child(source);
      changed |= !child.wire.empty();
      absl::StrAppend(&wire, fields.empty() ? "" : ", ", name,
                      name.empty() ? "" : " ", Wire(child, source));
      auto field = name.empty()            ? absl::StrCat(fields.size() + 1)
                   : name.starts_with('`') ? Unescaped(name)
                                           : std::string{name};
      fields.emplace_back(duckdb::Identifier{std::move(field)}, child.type);
      result.children.push_back(std::move(child));
    } while (Next());
    result.type = LogicalType::STRUCT(std::move(fields));
    if (changed) {
      result.wire = absl::StrCat("Tuple(", wire, ")");
    }
    return result;
  }

  ClickHouseType Type() {
    const auto name = Word();
    if (_failed) {
      return {};
    }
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
      if (_failed) {
        return {};
      }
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
      if (_failed || width > duckdb::Decimal::MAX_WIDTH_DECIMAL) {
        Fail();
        return {};
      }
      result.type = LogicalType::DECIMAL(static_cast<uint8_t>(width),
                                         static_cast<uint8_t>(scale));
    } else if (name == "DateTime64") {
      const auto precision = Number();
      const auto zone = Consume(',') ? Quoted() : std::string_view{};
      result.type = LogicalType::TIMESTAMP;
      result.time = ClickHouseTime::DateTime64;
      if (precision != 6) {
        result.wire =
          absl::StrCat("DateTime64(6", zone.empty() ? "" : ", ", zone, ")");
      }
    } else if (name == "DateTime") {
      result.type = LogicalType::TIMESTAMP;
      result.time = ClickHouseTime::DateTime;
      result.wire = absl::StrCat("DateTime64(6, ", Quoted(), ")");
    } else if (name == "FixedString") {
      Number();
      result.type = LogicalType::VARCHAR;
      result.wire = "String";
    } else if (name == "Enum8" || name == "Enum16") {
      std::vector<ClickHouseEnum::Entry> entries;
      do {
        auto label = Unescaped(Quoted());
        Expect('=');
        entries.emplace_back(static_cast<int16_t>(Number()), std::move(label));
      } while (Next());
      result.type = LogicalType::VARCHAR;
      result.labels = std::make_unique<const ClickHouseEnum>(entries);
    } else {
      Fail();
    }
    Expect(')');
    return result;
  }

  std::string_view _text;
  size_t _pos = 0;
  bool _failed = false;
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

bool ComparesDifferently(const LogicalType& type,
                         std::string_view remote_type) {
  switch (type.id()) {
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::UUID:
      return true;
    default:
      break;
  }
  const auto names = [&](std::string_view part) {
    return absl::StrContains(remote_type, part);
  };
  return (IsCompound(type) && (names("Float32") || names("Float64") ||
                               names("UUID") || names("Date"))) ||
         names("Enum8(") || names("Enum16(") || names("IPv4") ||
         names("IPv6") || names("JSON") || names("Variant(") ||
         names("Dynamic");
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
    const auto width = duckdb::DecimalType::GetWidth(type.type);
    return absl::StrCat("reinterpret(", column, ", '",
                        width <= duckdb::Decimal::MAX_WIDTH_INT32   ? "Int32"
                        : width <= duckdb::Decimal::MAX_WIDTH_INT64 ? "Int64"
                                                                    : "Int128",
                        "')");
  }
  return type.wire.empty()
           ? column
           : absl::StrCat("CAST(", column, " AS ", type.wire, ")");
}

int64_t Raw(duckdb::date_t value) { return value.days; }
int64_t Raw(duckdb::timestamp_t value) { return value.value; }
duckdb::Value Show(duckdb::date_t value) { return duckdb::Value::DATE(value); }
duckdb::Value Show(duckdb::timestamp_t value) {
  return duckdb::Value::TIMESTAMP(value);
}

[[noreturn]] void ThrowOutOfRange(const duckdb::Value& value,
                                  std::string_view type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_FIELD_OVERFLOW),
                  ERR_MSG(value.type().ToString(), " value ", value.ToString(),
                          " is out of range for the ClickHouse type ", type));
}

template<typename T>
void CheckValues(Vector& vector, idx_t count, int64_t low, int64_t high,
                 std::string_view type) {
  duckdb::UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  const auto* values = duckdb::UnifiedVectorFormat::GetData<T>(format);
  for (idx_t row = 0; row != count; ++row) {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      continue;
    }
    const auto value = values[index];
    if (!value.IsFinite() || Raw(value) < low || Raw(value) > high) {
      ThrowOutOfRange(Show(value), type);
    }
  }
}

bool HasLabels(const ClickHouseType& type) {
  return type.labels || absl::c_any_of(type.children, HasLabels);
}

template<typename T>
void MapLabels(const ClickHouseEnum& labels, Vector& source, Vector& target,
               idx_t count) {
  duckdb::UnifiedVectorFormat format;
  source.ToUnifiedFormat(format);
  const auto* values = duckdb::UnifiedVectorFormat::GetData<T>(format);
  const auto* names =
    duckdb::FlatVector::GetData<duckdb::string_t>(labels.labels);
  auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(target);
  auto& validity = duckdb::FlatVector::ValidityMutable(target);
  const auto* positions = labels.positions.data();
  const auto known = static_cast<uint32_t>(labels.positions.size());
  const auto first = labels.first;
  for (idx_t row = 0; row != count; ++row) {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      validity.SetInvalid(row);
      continue;
    }
    const auto at = static_cast<uint32_t>(int32_t{values[index]} - first);
    const auto position = at < known ? positions[at] : ClickHouseEnum::kUnknown;
    out[row] = position != ClickHouseEnum::kUnknown
                 ? names[position]
                 : duckdb::StringVector::AddString(
                     target, absl::StrCat(int32_t{values[index]}));
  }
  duckdb::StringVector::AddHeapReference(target, labels.labels);
}

std::string Literals(const std::vector<duckdb::Value>& values) {
  return absl::StrJoin(values, ", ",
                       [](std::string* out, const duckdb::Value& value) {
                         absl::StrAppend(out, ClickHouseLiteral(value));
                       });
}

[[noreturn]] void ThrowNoType(const LogicalType& type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("ClickHouse has no type for ", type.ToString()));
}

}  // namespace

ClickHouseEnum::ClickHouseEnum(std::span<const Entry> entries)
  : labels{LogicalType::VARCHAR, std::max<idx_t>(entries.size(), 1)} {
  if (entries.empty()) {
    return;
  }
  const auto [low, high] =
    absl::c_minmax_element(entries, [](const Entry& left, const Entry& right) {
      return left.value < right.value;
    });
  first = low->value;
  positions.assign(high->value - first + 1, kUnknown);
  auto* names = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(labels);
  for (size_t i = 0; i != entries.size(); ++i) {
    names[i] = duckdb::StringVector::AddString(labels, entries[i].label);
    positions[entries[i].value - first] = static_cast<int32_t>(i);
  }
}

void AddClickHouseColumn(catalog::RemoteObject& object, ClickHouseOwn& own,
                         std::string name, std::string type,
                         bool binary_as_blob) {
  auto quoted = QuotedName(kClickHouseDialect, name);
  auto parsed = TypeParser{type}.Parse();
  const bool blob =
    binary_as_blob && (type == "String" || type.starts_with("FixedString("));
  auto logical = blob     ? LogicalType{LogicalType::BLOB}
                 : parsed ? parsed->type
                          : LogicalType{LogicalType::VARCHAR};
  auto select =
    parsed ? Select(quoted, *parsed) : absl::StrCat("toString(", quoted, ")");
  const bool comparable = parsed && !ComparesDifferently(logical, type);
  const auto column = static_cast<uint32_t>(object.columns.size());
  const bool checked = parsed && (select != quoted || HasLabels(*parsed));
  if (parsed) {
    parsed->column = column;
    parsed->checked = checked;
  }
  own.columns.push_back({
    .name = std::move(quoted),
    .nested = checked && own.lags,
  });
  own.types.push_back(std::move(parsed));
  object.columns.push_back({
    .name = std::move(name),
    .remote_type = std::move(type),
    .type = std::move(logical),
    .comparable = comparable,
  });
  own.columns.back().select =
    checked ? absl::StrCat("if(", ClickHouseTypeCheck(own, object, column),
                           ", ", select, ", ", select, ")")
            : std::move(select);
}

std::string ClickHouseTypeCheck(const ClickHouseOwn& own,
                                const catalog::RemoteObject& object,
                                uint32_t column) {
  const std::string_view type = object.columns[column].remote_type;
  auto actual = absl::StrCat("toTypeName(", own.columns[column].name, ")");
  auto expected = QuotedText(kClickHouseDialect, type);
  if (absl::StrContains(type, "Tuple(")) {
    expected =
      absl::StrCat("toTypeName(defaultValueOfTypeName(", expected, "))");
  } else if (const auto* parsed = own.TypeOf(column);
             parsed && HasLabels(*parsed)) {
    actual = absl::StrCat("xxHash64(", actual, ")");
    expected = absl::StrCat(duckdb_zstd::XXH64(type.data(), type.size(), 0));
  }
  return absl::StrCat("toUInt8(if(", actual, " = ", expected, ", '1', '",
                      kChangedColumn, column, "'))");
}

std::optional<uint32_t> ClickHouseChangedColumn(std::string_view error) {
  const auto start = absl::StrCat("Cannot parse string '", kChangedColumn);
  const auto at = error.find(start);
  if (at == std::string_view::npos) {
    return std::nullopt;
  }
  error.remove_prefix(at + start.size());
  uint32_t column = 0;
  return absl::SimpleAtoi(error.substr(0, error.find('\'')), &column)
           ? std::optional{column}
           : std::nullopt;
}

void ClickHouseConvert(duckdb::ClientContext& context,
                       const ClickHouseType* type, Vector& source,
                       Vector& target, idx_t count) {
  if (source.GetType() == target.GetType()) {
    target.Reference(source);
    return;
  }
  if (!type || !HasLabels(*type)) {
    duckdb::VectorOperations::Cast(context, source, target, count);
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
  duckdb::FlatVector::SetValidity(target, duckdb::FlatVector::Validity(source));
  switch (target.GetType().id()) {
    case LogicalTypeId::LIST:
    case LogicalTypeId::MAP: {
      std::copy_n(
        duckdb::FlatVector::GetData<duckdb::list_entry_t>(source), count,
        duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(target));
      const auto size = duckdb::ListVector::GetListSize(source);
      duckdb::ListVector::Reserve(target, size);
      auto& from = duckdb::ListVector::GetChildMutable(source);
      auto& to = duckdb::ListVector::GetChildMutable(target);
      if (target.GetType().id() == LogicalTypeId::LIST) {
        ClickHouseConvert(context, &type->children[0], from, to, size);
      } else {
        from.Flatten();
        duckdb::FlatVector::SetValidity(to, duckdb::FlatVector::Validity(from));
        for (idx_t i = 0; i != 2; ++i) {
          ClickHouseConvert(context, &type->children[i],
                            duckdb::StructVector::GetEntries(from)[i],
                            duckdb::StructVector::GetEntries(to)[i], size);
        }
      }
      duckdb::ListVector::SetListSize(target, size);
      return;
    }
    case LogicalTypeId::STRUCT:
      for (idx_t i = 0; i != type->children.size(); ++i) {
        ClickHouseConvert(context, &type->children[i],
                          duckdb::StructVector::GetEntries(source)[i],
                          duckdb::StructVector::GetEntries(target)[i], count);
      }
      return;
    default:
      duckdb::VectorOperations::Cast(context, source, target, count);
  }
}

void ClickHouseConvert(duckdb::ClientContext& context,
                       duckdb::DataChunk& source, duckdb::DataChunk& target,
                       idx_t count,
                       std::span<const ClickHouseType* const> types) {
  for (idx_t i = 0; i != target.ColumnCount(); ++i) {
    ClickHouseConvert(context, i < types.size() ? types[i] : nullptr,
                      source.data[i], target.data[i], count);
  }
  target.SetChildCardinality(count);
}

bool HasTime(const ClickHouseType& type) {
  return type.time != ClickHouseTime::None ||
         absl::c_any_of(type.children, HasTime);
}

void CheckClickHouseRange(const ClickHouseType& type, Vector& vector,
                          idx_t count) {
  switch (vector.GetType().id()) {
    case LogicalTypeId::LIST:
      if (type.children.size() == 1) {
        CheckClickHouseRange(type.children[0],
                             duckdb::ListVector::GetChildMutable(vector),
                             duckdb::ListVector::GetListSize(vector));
      }
      return;
    case LogicalTypeId::MAP:
      if (type.children.size() == 2) {
        const auto size = duckdb::ListVector::GetListSize(vector);
        CheckClickHouseRange(type.children[0],
                             duckdb::MapVector::GetKeys(vector), size);
        CheckClickHouseRange(type.children[1],
                             duckdb::MapVector::GetValues(vector), size);
      }
      return;
    case LogicalTypeId::STRUCT: {
      auto& fields = duckdb::StructVector::GetEntries(vector);
      for (idx_t i = 0; i < fields.size() && i < type.children.size(); ++i) {
        CheckClickHouseRange(type.children[i], fields[i], count);
      }
      return;
    }
    case LogicalTypeId::DATE:
      if (type.time == ClickHouseTime::Date) {
        CheckValues<duckdb::date_t>(vector, count, 0, 65535, "Date");
      } else if (type.time == ClickHouseTime::Date32) {
        CheckValues<duckdb::date_t>(vector, count, kDate32Min, kDate32Max,
                                    "Date32");
      }
      return;
    case LogicalTypeId::TIMESTAMP:
      if (type.time == ClickHouseTime::DateTime) {
        CheckValues<duckdb::timestamp_t>(
          vector, count, 0, int64_t{4294967296} * 1000000 - 1, "DateTime");
      } else if (type.time == ClickHouseTime::DateTime64) {
        CheckValues<duckdb::timestamp_t>(
          vector, count, int64_t{-2208988800} * 1000000,
          int64_t{10413792000} * 1000000 - 1, "DateTime64");
      }
      return;
    default:
      return;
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
        ClickHouseSendType(duckdb::ListType::GetChildType(type)));
    case LogicalTypeId::MAP:
      return LogicalType::MAP(
        ClickHouseSendType(duckdb::MapType::KeyType(type)),
        ClickHouseSendType(duckdb::MapType::ValueType(type)));
    case LogicalTypeId::STRUCT: {
      duckdb::child_list_t<LogicalType> fields;
      fields.reserve(duckdb::StructType::GetChildCount(type));
      for (const auto& [name, child] :
           duckdb::StructType::GetChildTypes(type)) {
        fields.emplace_back(name, ClickHouseSendType(child));
      }
      return LogicalType::STRUCT(std::move(fields));
    }
    default:
      return type;
  }
}

LogicalType ClickHouseStoredType(const LogicalType& type) {
  const auto parsed = TypeParser{ClickHouseTypeName(type, true)}.Parse();
  return parsed ? parsed->type : LogicalType{LogicalType::VARCHAR};
}

std::string ClickHouseTypeName(const LogicalType& type, bool nullable) {
  const auto child_name = [](const LogicalType& child) {
    return ClickHouseTypeName(child, !IsCompound(child));
  };
  const auto name = [&] -> std::string {
    switch (type.id()) {
      case LogicalTypeId::BOOLEAN:
        return "Bool";
      case LogicalTypeId::TINYINT:
        return "Int8";
      case LogicalTypeId::SMALLINT:
        return "Int16";
      case LogicalTypeId::INTEGER:
        return "Int32";
      case LogicalTypeId::BIGINT:
        return "Int64";
      case LogicalTypeId::HUGEINT:
        return "Int128";
      case LogicalTypeId::UTINYINT:
        return "UInt8";
      case LogicalTypeId::USMALLINT:
        return "UInt16";
      case LogicalTypeId::UINTEGER:
        return "UInt32";
      case LogicalTypeId::UBIGINT:
        return "UInt64";
      case LogicalTypeId::UHUGEINT:
        return "UInt128";
      case LogicalTypeId::FLOAT:
        return "Float32";
      case LogicalTypeId::DOUBLE:
        return "Float64";
      case LogicalTypeId::VARCHAR:
      case LogicalTypeId::BLOB:
        return "String";
      case LogicalTypeId::DATE:
        return "Date32";
      case LogicalTypeId::TIMESTAMP_SEC:
        return "DateTime64(0)";
      case LogicalTypeId::TIMESTAMP_MS:
        return "DateTime64(3)";
      case LogicalTypeId::TIMESTAMP:
        return "DateTime64(6)";
      case LogicalTypeId::TIMESTAMP_NS:
        return "DateTime64(9)";
      case LogicalTypeId::UUID:
        return "UUID";
      case LogicalTypeId::DECIMAL:
        return absl::StrCat("Decimal(", duckdb::DecimalType::GetWidth(type),
                            ", ", duckdb::DecimalType::GetScale(type), ")");
      case LogicalTypeId::ENUM: {
        const auto size = duckdb::EnumType::GetSize(type);
        std::string text = size <= 127 ? "Enum8(" : "Enum16(";
        for (idx_t i = 0; i != size; ++i) {
          absl::StrAppend(
            &text, i == 0 ? "" : ", ",
            QuotedText(kClickHouseDialect,
                       duckdb::EnumType::GetString(type, i).AsView()),
            " = ", i + 1);
        }
        return absl::StrCat(text, ")");
      }
      case LogicalTypeId::LIST:
        return absl::StrCat(
          "Array(", child_name(duckdb::ListType::GetChildType(type)), ")");
      case LogicalTypeId::STRUCT: {
        std::string text = "Tuple(";
        for (idx_t i = 0; i != duckdb::StructType::GetChildCount(type); ++i) {
          absl::StrAppend(
            &text, i == 0 ? "" : ", ",
            QuotedName(kClickHouseDialect,
                       duckdb::StructType::GetChildName(type, i)),
            " ", child_name(duckdb::StructType::GetChildType(type, i)));
        }
        return absl::StrCat(text, ")");
      }
      case LogicalTypeId::MAP:
        return absl::StrCat(
          "Map(", ClickHouseTypeName(duckdb::MapType::KeyType(type), false),
          ", ", child_name(duckdb::MapType::ValueType(type)), ")");
      default:
        ThrowNoType(type);
    }
  }();
  return nullable && !IsCompound(type) ? absl::StrCat("Nullable(", name, ")")
                                       : name;
}

std::string ClickHouseLiteral(const duckdb::Value& value) {
  std::string out;
  if (kClickHouseDialect.append_constant(out, value)) {
    return out;
  }
  switch (value.type().id()) {
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
      return value.ToString();
    case LogicalTypeId::DATE: {
      const auto days = value.GetValue<duckdb::date_t>().days;
      if (days < kDate32Min || days > kDate32Max) {
        ThrowOutOfRange(value, "Date32");
      }
      return absl::StrCat("toDate32(", days, ")");
    }
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ: {
      const auto timestamp = value.DefaultCastAs(LogicalType::TIMESTAMP)
                               .GetValue<duckdb::timestamp_t>();
      if (!timestamp.IsFinite()) {
        ThrowOutOfRange(value, "DateTime64");
      }
      return absl::StrCat("fromUnixTimestamp64Micro(", timestamp.value, ")");
    }
    case LogicalTypeId::UUID:
      return absl::StrCat("toUUID('", value.ToString(), "')");
    case LogicalTypeId::LIST:
      return absl::StrCat("[", Literals(duckdb::ListValue::GetChildren(value)),
                          "]");
    case LogicalTypeId::ARRAY:
      return absl::StrCat("[", Literals(duckdb::ArrayValue::GetChildren(value)),
                          "]");
    case LogicalTypeId::STRUCT:
      return absl::StrCat(
        "tuple(", Literals(duckdb::StructValue::GetChildren(value)), ")");
    case LogicalTypeId::MAP:
      return absl::StrCat(
        "map(",
        absl::StrJoin(duckdb::MapValue::GetChildren(value), ", ",
                      [](std::string* text, const duckdb::Value& entry) {
                        absl::StrAppend(
                          text,
                          Literals(duckdb::StructValue::GetChildren(entry)));
                      }),
        ")");
    default:
      return QuotedText(kClickHouseDialect, value.ToString());
  }
}

}  // namespace sdb::remote
