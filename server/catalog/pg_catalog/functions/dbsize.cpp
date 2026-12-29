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

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>
#include <absl/numeric/int128.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/log/log.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/catalog/system/sizes.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/version.hpp"
#include "server/parser/qualified_name.hpp"

using sdb::catalog::AclMode;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

template<bool Data, bool Indexes>
std::optional<uint64_t> RelationSize(const Session& session, uint64_t oid) {
  const auto relation = FindRelation(session, oid);
  if (!relation) {
    return std::nullopt;
  }
  if (relation.key) {
    return 0;
  }
  const auto& object = *relation.object;
  return (Data ? RelationBytes(object) : 0) +
         (Indexes ? IndexesBytes(session.View(), object.header.oid) : 0);
}

constexpr std::string_view kForkNames[] = {"main", "fsm", "vm", "init"};

std::optional<uint64_t> ForkSize(const Session& session, uint64_t oid,
                                 std::string_view fork) {
  const auto bytes = RelationSize<true, false>(session, oid);
  if (bytes && !absl::c_linear_search(kForkNames, fork)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("invalid fork name"),
      ERR_HINT(
        "Valid fork names are \"main\", \"fsm\", \"vm\", and \"init\"."));
  }
  return bytes && fork != "main" ? 0 : bytes;
}

using Key = std::variant<std::string_view, int64_t>;

[[noreturn]] void ThrowMissing(int code, std::string_view noun,
                               const Key& key) {
  const auto text = std::visit(
    absl::Overload{
      [](std::string_view name) { return absl::StrCat("\"", name, "\""); },
      [](int64_t oid) { return absl::StrCat("with OID ", oid); },
    },
    key);
  THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG(noun, " ", text, " does not exist"));
}

const Object* FindOfKind(const catalog::CatalogView& view, int64_t oid,
                         Kind kind) {
  if (!std::in_range<Oid>(oid)) {
    return nullptr;
  }
  const auto& object = view.Find(static_cast<Oid>(oid));
  return object && object->header.kind == kind ? object.get() : nullptr;
}

template<typename ByName>
int64_t OidOf(const Key& key, const ByName& by_name) {
  return std::visit(
    absl::Overload{
      [&](std::string_view name) -> int64_t { return by_name(name); },
      [](int64_t oid) { return oid; },
    },
    key);
}

uint64_t DatabaseSize(const Session& session, const Key& key) {
  const auto& view = session.View();
  const auto& role = session.Role();
  const auto oid = OidOf(key, [&](std::string_view name) {
    const auto own = catalog::FindDatabase(view.Session(), name);
    return own != 0 ? own : catalog::FindDatabase(view.Stored(), name);
  });
  const auto* database = FindOfKind(view, oid, Kind::Database);
  if (!database || (!role.Uses(duckdb::RoleCapability::ReadAllStats) &&
                    !Check(view, role, *database, AclMode::Connect))) {
    ThrowMissing(std::holds_alternative<int64_t>(key)
                   ? ERRCODE_UNDEFINED_OBJECT
                   : ERRCODE_UNDEFINED_DATABASE,
                 "database", key);
  }
  return DatabaseBytes(view, database->header.oid);
}

uint64_t SchemaSize(const Session& session, const Key& key) {
  const auto* schema = std::visit(
    absl::Overload{
      [&](std::string_view text) {
        const duckdb::QualifiedName name{duckdb::Identifier{text}};
        return session.lookup.Find(NameSet::Schemas, {.name = name});
      },
      [&](int64_t oid) {
        return FindShown(session, static_cast<uint64_t>(oid), Kind::Schema);
      },
    },
    key);
  if (!schema) {
    ThrowMissing(ERRCODE_UNDEFINED_SCHEMA, "schema", key);
  }
  return SchemaBytes(session.View(), schema->header.oid);
}

duckdb::idx_t CurrentTablespace(const Session& session) {
  const auto& place = session.View().Find(session.lookup.Scope().place);
  const auto* database =
    place ? place->If<catalog::DatabaseDefinition>() : nullptr;
  return database ? TablespaceOf(*database) : kPgDefaultTablespace;
}

uint64_t TablespaceSize(const Session& session, const Key& key) {
  const auto& view = session.View();
  const auto& role = session.Role();
  const auto oid = OidOf(key, [&](std::string_view name) {
    const catalog::NameView asked{0, NameSet::Tablespaces, name};
    const auto stored = view.Stored().Find(asked);
    return stored != 0 ? stored
                       : catalog::Builtins::Get().Version().Find(asked);
  });
  const auto* tablespace = FindOfKind(view, oid, Kind::Tablespace);
  if (!tablespace) {
    ThrowMissing(ERRCODE_UNDEFINED_OBJECT, "tablespace", key);
  }
  if (tablespace->header.oid != CurrentTablespace(session) &&
      !role.Uses(duckdb::RoleCapability::ReadAllStats)) {
    Check(view, role, *tablespace, AclMode::Create).Require();
  }
  const auto& transactions = catalog::Transactions::Get();
  if (tablespace->header.oid == kPgGlobalTablespace) {
    const auto* log = transactions.GetLog();
    return log ? log->Size() : 0;
  }
  const auto& directory = tablespace->running
                            ? tablespace->RunningAs<catalog::Location>().Path()
                            : transactions.Directory().directory;
  if (directory.empty()) {
    return 0;
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  return catalog::StorageBytes(catalog::StoreDirOf(directory));
}

std::optional<std::string_view> TablespaceLocation(const Session& session,
                                                   uint64_t oid) {
  const auto* tablespace = FindOfKind(
    session.View(),
    static_cast<int64_t>(oid == 0 ? CurrentTablespace(session) : oid),
    Kind::Tablespace);
  return tablespace
           ? std::optional<
               std::string_view>{tablespace->As<catalog::TablespaceDefinition>()
                                   .location}
           : std::nullopt;
}

template<auto Size, typename T>
uint64_t SizeOf(const Session& session, T key) {
  return Size(session, key);
}

struct SizeUnit {
  std::string_view name;
  int32_t bits;
  uint32_t limit;
  bool round;
};

constexpr SizeUnit kSizeUnits[] = {
  {"bytes", 0, 10 * 1024, false},  {"kB", 10, 20 * 1024 - 1, true},
  {"MB", 20, 20 * 1024 - 1, true}, {"GB", 30, 20 * 1024 - 1, true},
  {"TB", 40, 20 * 1024 - 1, true}, {"PB", 50, 20 * 1024 - 1, true},
};

constexpr int64_t kMaxSizeExponent = std::numeric_limits<int32_t>::max() / 2;
constexpr int64_t kMaxNumericWeight = 131071;
constexpr int64_t kMaxNumericScale = 16383;

size_t SkipDigits(std::string_view text, size_t pos) {
  while (pos < text.size() && absl::ascii_isdigit(text[pos])) {
    ++pos;
  }
  return pos;
}

size_t SkipSpaces(std::string_view text, size_t pos) {
  while (pos < text.size() && absl::ascii_isspace(text[pos])) {
    ++pos;
  }
  return pos;
}

bool IsSign(std::string_view text, size_t pos) {
  return pos < text.size() && (text[pos] == '+' || text[pos] == '-');
}

[[noreturn]] void ThrowInvalidSize(std::string_view text) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("invalid size: \"", text, "\""));
}

[[noreturn]] void ThrowNumericOverflow() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("value overflows numeric format"));
}

struct SizeNumber {
  std::string_view integer;
  std::string_view fraction;
  int64_t exponent;
};

std::optional<uint64_t> RoundedMagnitude(const SizeNumber& number,
                                         int32_t bits) {
  const uint64_t multiplier = uint64_t{1} << bits;
  const auto shift =
    number.exponent - static_cast<int64_t>(number.fraction.size());
  int64_t place = shift;
  uint64_t magnitude = 0;
  uint64_t round = 0;
  bool overflow = false;
  const auto emit = [&](uint64_t digit) {
    if (place == -1) {
      round = digit;
    } else if (place >= 0 && digit != 0) {
      if (place >= duckdb::NumericHelper::CACHED_POWERS_OF_TEN) {
        overflow = true;
      } else {
        magnitude += digit * static_cast<uint64_t>(
                               duckdb::NumericHelper::POWERS_OF_TEN[place]);
      }
    }
    ++place;
  };
  uint64_t carry = 0;
  for (const auto digits : {number.fraction, number.integer}) {
    for (auto it = digits.rbegin(); it != digits.rend(); ++it) {
      const auto product =
        static_cast<uint64_t>(*it - '0') * multiplier + carry;
      emit(product % 10);
      carry = product / 10;
    }
  }
  for (; carry != 0; carry /= 10) {
    emit(carry % 10);
  }
  if (overflow) {
    return std::nullopt;
  }
  return magnitude + (round >= 5 ? 1 : 0);
}

int64_t SizeBytes(std::string_view text) {
  auto pos = SkipSpaces(text, 0);
  const auto start = pos;
  const bool negative = IsSign(text, pos) && text[pos] == '-';
  if (IsSign(text, pos)) {
    ++pos;
  }
  SizeNumber number{};
  const auto integer = pos;
  pos = SkipDigits(text, pos);
  number.integer = text.substr(integer, pos - integer);
  if (pos < text.size() && text[pos] == '.') {
    const auto fraction = ++pos;
    pos = SkipDigits(text, pos);
    number.fraction = text.substr(fraction, pos - fraction);
  }
  if (number.integer.empty() && number.fraction.empty()) {
    ThrowInvalidSize(text);
  }
  if (pos < text.size() && absl::ascii_tolower(text[pos]) == 'e') {
    auto cursor = SkipSpaces(text, pos + 1);
    const bool spaced = cursor != pos + 1;
    const bool negative_exponent = IsSign(text, cursor) && text[cursor] == '-';
    if (IsSign(text, cursor)) {
      ++cursor;
    }
    const auto digits = cursor;
    cursor = SkipDigits(text, cursor);
    if (cursor != digits) {
      if (spaced) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("invalid input syntax for type numeric: \"",
                                text.substr(start, cursor - start), "\""));
      }
      for (const auto digit : text.substr(digits, cursor - digits)) {
        number.exponent = number.exponent * 10 + (digit - '0');
        if (number.exponent > kMaxSizeExponent) {
          ThrowNumericOverflow();
        }
      }
      if (negative_exponent) {
        number.exponent = -number.exponent;
      }
      pos = cursor;
    }
  }
  if (static_cast<int64_t>(number.fraction.size()) - number.exponent >
      kMaxNumericScale) {
    ThrowNumericOverflow();
  }
  const auto lead = number.integer.find_first_not_of('0');
  const auto fraction_lead = number.fraction.find_first_not_of('0');
  if (lead != std::string_view::npos ||
      fraction_lead != std::string_view::npos) {
    const auto weight =
      lead != std::string_view::npos
        ? static_cast<int64_t>(number.integer.size() - lead) - 1
        : -static_cast<int64_t>(fraction_lead) - 1;
    if (weight + number.exponent > kMaxNumericWeight) {
      ThrowNumericOverflow();
    }
  }
  int32_t bits = 0;
  if (const auto unit = absl::StripAsciiWhitespace(text.substr(pos));
      !unit.empty()) {
    const auto* found = absl::c_find_if(kSizeUnits, [&](const SizeUnit& size) {
      return absl::EqualsIgnoreCase(size.name, unit);
    });
    if (found != std::end(kSizeUnits)) {
      bits = found->bits;
    } else if (!absl::EqualsIgnoreCase(unit, "B")) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid size: \"", text, "\""),
        ERR_DETAIL("Invalid size unit: \"", unit, "\"."),
        ERR_HINT("Valid units are \"bytes\", \"B\", \"kB\", \"MB\", \"GB\", "
                 "\"TB\", and \"PB\"."));
    }
  }
  const auto magnitude = RoundedMagnitude(number, bits);
  const auto limit =
    static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) +
    (negative ? 1 : 0);
  if (!magnitude || *magnitude > limit) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("bigint out of range"));
  }
  return negative ? static_cast<int64_t>(~*magnitude + 1)
                  : static_cast<int64_t>(*magnitude);
}

absl::int128 Magnitude(absl::int128 value) {
  return value < 0 ? -value : value;
}

std::string PrettySize(absl::int128 size) {
  for (size_t i = 0;; ++i) {
    const auto& unit = kSizeUnits[i];
    if (i + 1 == std::size(kSizeUnits) || Magnitude(size) < unit.limit) {
      if (unit.round) {
        size = (size + (size < 0 ? -1 : 1)) / 2;
      }
      return absl::StrCat(duckdb::hugeint_t::FromInt128(size).ToString(), " ",
                          unit.name);
    }
    const auto& next = kSizeUnits[i + 1];
    size /= absl::int128{1}
            << (next.bits - unit.bits - next.round + unit.round);
  }
}

std::string PrettyBytes(int64_t size) { return PrettySize(size); }

template<typename T>
void PrettyDecimalFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                           duckdb::Vector& result) {
  uint8_t width;
  uint8_t scale;
  args.data[0].GetType().GetDecimalProperties(width, scale);
  absl::int128 factor = 1;
  for (uint8_t i = 0; i < scale; ++i) {
    factor *= 10;
  }
  duckdb::UnaryExecutor::Execute<T, duckdb::string_t>(
    args.data[0], result, args.size(), [&](T value) {
      absl::int128 raw;
      if constexpr (std::is_same_v<T, duckdb::hugeint_t>) {
        raw = value.ToInt128();
      } else {
        raw = value;
      }
      const auto integral = raw / factor;
      if (Magnitude(integral) < kSizeUnits[0].limit) {
        return duckdb::StringVector::AddString(
          result, absl::StrCat(duckdb::Decimal::ToString(value, width, scale),
                               " ", kSizeUnits[0].name));
      }
      return duckdb::StringVector::AddString(result, PrettySize(integral));
    });
}

std::unique_ptr<duckdb::FunctionData> BindPrettyDecimal(
  duckdb::BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  uint8_t width;
  uint8_t scale;
  input.GetArguments()[0]->GetReturnType().GetDecimalProperties(width, scale);
  const auto type = duckdb::LogicalType::DECIMAL(width, scale);
  function.GetArguments()[0] = type;
  switch (type.InternalType()) {
    case duckdb::PhysicalType::INT16:
      function.SetFunctionCallback(PrettyDecimalFunction<int16_t>);
      break;
    case duckdb::PhysicalType::INT32:
      function.SetFunctionCallback(PrettyDecimalFunction<int32_t>);
      break;
    case duckdb::PhysicalType::INT64:
      function.SetFunctionCallback(PrettyDecimalFunction<int64_t>);
      break;
    default:
      function.SetFunctionCallback(PrettyDecimalFunction<duckdb::hugeint_t>);
      break;
  }
  return nullptr;
}

template<auto Size>
SystemScalar SizeByName(std::string_view name) {
  return {
    .name = name,
    .function = Scalar<&SizeOf<Size, std::string_view>>(
      {duckdb::LogicalType::VARCHAR}, duckdb::LogicalType::BIGINT),
    .stability = duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY,
    .fallible = true,
  };
}

template<auto Size>
SystemScalar SizeByOid(std::string_view name, duckdb::LogicalType oid) {
  return {
    .name = name,
    .function = Scalar<&SizeOf<Size, int64_t>>({std::move(oid)},
                                               duckdb::LogicalType::BIGINT),
    .stability = duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY,
    .fallible = true,
  };
}

}  // namespace

void RegisterDbsizeFunctions(duckdb::BuiltinFunctions& loader) {
  using enum duckdb::FunctionStability;
  const auto oid = irs::pg::OID();
  const auto regclass = irs::pg::REGCLASS();
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto int8 = duckdb::LogicalType::BIGINT;
  const duckdb::LogicalType decimal{duckdb::LogicalTypeId::DECIMAL};
  RegisterScalars(
    loader,
    {
      {"pg_relation_size", Scalar<&RelationSize<true, false>>({regclass}, int8),
       CONSISTENT_WITHIN_QUERY},
      {.name = "pg_relation_size",
       .function = Scalar<&ForkSize>({regclass, text}, int8),
       .stability = CONSISTENT_WITHIN_QUERY,
       .fallible = true},
      {"pg_table_size", Scalar<&RelationSize<true, false>>({regclass}, int8),
       CONSISTENT_WITHIN_QUERY},
      {"pg_total_relation_size",
       Scalar<&RelationSize<true, true>>({regclass}, int8),
       CONSISTENT_WITHIN_QUERY},
      {"pg_indexes_size", Scalar<&RelationSize<false, true>>({regclass}, int8),
       CONSISTENT_WITHIN_QUERY},
      SizeByName<&DatabaseSize>("pg_database_size"),
      SizeByOid<&DatabaseSize>("pg_database_size", int8),
      SizeByName<&SchemaSize>("pg_schema_size"),
      SizeByOid<&SchemaSize>("pg_schema_size", int8),
      SizeByName<&TablespaceSize>("pg_tablespace_size"),
      SizeByOid<&TablespaceSize>("pg_tablespace_size", oid),
      {"pg_tablespace_location", Scalar<&TablespaceLocation>({oid}, text)},
      {.name = "pg_size_bytes",
       .function = Scalar<&SizeBytes>({text}, int8),
       .stability = CONSISTENT,
       .fallible = true},
      {"pg_size_pretty", Scalar<&PrettyBytes>({int8}, text), CONSISTENT},
      {"pg_size_pretty",
       duckdb::ScalarFunction{{decimal}, text, nullptr, BindPrettyDecimal},
       CONSISTENT},
    });
}

}  // namespace sdb::pg
