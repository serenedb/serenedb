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
#include <absl/functional/function_ref.h>
#include <absl/numeric/int128.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/database_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/common/types/cast_helpers.hpp>
#include <iresearch/common/types/decimal.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/storage/database_size.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/database_directory.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "catalog/entry/tablespace.h"
#include "catalog/log.h"
#include "catalog/transaction.h"
#include "connector/common.h"
#include "pg/catalog/functions/functions.h"
#include "pg/catalog/oids.h"
#include "pg/catalog/utils/lookup.h"
#include "pg/connection_context.h"
#include "search/store.h"

using irs::pg::OID;

namespace sdb::pg {
namespace {

int64_t SearchTableBytes(const catalog::SearchTableEntry& table) {
  // Introspection must not open a store as a side effect: report only what
  // is already open.
  const auto& store = *table.Storage();
  return store.HasVersions() ? static_cast<int64_t>(store.ByteSize()) : 0;
}

void VisitEntries(duckdb::ClientContext& context, duckdb::Catalog& catalog,
                  duckdb::CatalogType type, std::string_view only_schema,
                  absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  std::vector<std::reference_wrapper<duckdb::CatalogEntry>> entries;
  for (auto& schema : catalog.GetSchemas(context)) {
    if (!only_schema.empty() && schema.get().name != only_schema) {
      continue;
    }
    schema.get().Scan(context, type, [&](duckdb::CatalogEntry& entry) {
      entries.emplace_back(entry);
    });
  }
  for (auto& entry : entries) {
    callback(entry.get());
  }
}

int64_t RelationDataBytes(duckdb::TableCatalogEntry& table) {
  if (catalog::IsSearchTable(table)) {
    return SearchTableBytes(table.Cast<catalog::SearchTableEntry>());
  }
  return 0;
}

int64_t IndexEntryBytes(const duckdb::IndexCatalogEntry& index) {
  if (!catalog::IsInvertedIndex(index)) {
    return 0;
  }
  const auto& storage = index.Cast<catalog::InvertedIndexEntry>().Storage();
  if (!storage) {
    return 0;
  }
  return static_cast<int64_t>(storage->GetStats().indexSize);
}

int64_t TableIndexesTotalBytes(duckdb::ClientContext& context,
                               duckdb::TableCatalogEntry& table) {
  int64_t total = 0;
  table.ParentSchema(context).Scan(context, duckdb::CatalogType::INDEX_ENTRY,
                                   [&](duckdb::CatalogEntry& entry) {
                                     auto& index =
                                       entry.Cast<duckdb::IndexCatalogEntry>();
                                     if (index.table_oid == table.oid) {
                                       total += IndexEntryBytes(index);
                                     }
                                   });
  return total;
}

duckdb::DatabaseSize DatabaseStorageSize(duckdb::ClientContext& context,
                                         duckdb::Catalog& catalog,
                                         std::string_view only_schema) {
  int64_t bytes = 0;
  VisitEntries(context, catalog, duckdb::CatalogType::TABLE_ENTRY, only_schema,
               [&](duckdb::CatalogEntry& entry) {
                 if (entry.type == duckdb::CatalogType::TABLE_ENTRY) {
                   bytes +=
                     RelationDataBytes(entry.Cast<duckdb::TableCatalogEntry>());
                 }
               });
  VisitEntries(context, catalog, duckdb::CatalogType::INDEX_ENTRY, only_schema,
               [&](duckdb::CatalogEntry& entry) {
                 bytes +=
                   IndexEntryBytes(entry.Cast<duckdb::IndexCatalogEntry>());
               });
  duckdb::DatabaseSize result;
  result.bytes = static_cast<duckdb::idx_t>(bytes);
  return result;
}

std::optional<int64_t> RelationBytes(const Session& session, uint64_t oid,
                                     bool data, bool indexes) {
  auto relation = FindRelation(session, oid);
  if (!relation) {
    return std::nullopt;
  }
  if (relation->key || !relation->entry) {
    return 0;
  }
  auto& entry = *relation->entry;
  if (entry.type == duckdb::CatalogType::TABLE_ENTRY) {
    auto& table = entry.Cast<duckdb::TableCatalogEntry>();
    return (data ? RelationDataBytes(table) : 0) +
           (indexes ? TableIndexesTotalBytes(*session.context, table) : 0);
  }
  if (entry.type == duckdb::CatalogType::INDEX_ENTRY) {
    return data ? IndexEntryBytes(entry.Cast<duckdb::IndexCatalogEntry>()) : 0;
  }
  return 0;
}

template<bool Data, bool Indexes>
void RelationBytesFunction(duckdb::DataChunk& args,
                           duckdb::ExpressionState& state,
                           duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  const auto oids = args.data[0].Values<int64_t>();
  auto writer = duckdb::FlatVector::Writer<int64_t>(result, args.size());
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto oid = oids[row];
    const auto bytes =
      oid.IsValid()
        ? RelationBytes(session, static_cast<uint64_t>(oid.GetValue()), Data,
                        Indexes)
        : std::nullopt;
    if (bytes) {
      writer.WriteValue(*bytes);
    } else {
      writer.WriteNull();
    }
  }
}

constexpr std::string_view kForkNames[] = {"main", "fsm", "vm", "init"};

void RelationForkBytesFunction(duckdb::DataChunk& args,
                               duckdb::ExpressionState& state,
                               duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  const auto oids = args.data[0].Values<int64_t>();
  const auto forks = args.data[1].Values<duckdb::string_t>();
  auto writer = duckdb::FlatVector::Writer<int64_t>(result, args.size());
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto oid = oids[row];
    const auto fork = forks[row];
    if (!oid.IsValid() || !fork.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto name = fork.GetValue().AsView();
    const auto bytes = RelationBytes(
      session, static_cast<uint64_t>(oid.GetValue()), name == "main", false);
    if (!bytes) {
      writer.WriteNull();
      continue;
    }
    if (!absl::c_linear_search(kForkNames, name)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("invalid fork name"),
        ERR_HINT(
          "Valid fork names are \"main\", \"fsm\", \"vm\", and \"init\"."));
    }
    writer.WriteValue(*bytes);
  }
}

std::string KeyText(duckdb::string_t name) {
  return absl::StrCat("\"", name.AsView(), "\"");
}

std::string KeyText(int64_t oid) { return absl::StrCat("with OID ", oid); }

duckdb::optional_ptr<duckdb::CatalogEntry> DatabaseEntry(
  duckdb::ClientContext& context, duckdb::string_t name) {
  return FindDatabase(context, name.AsView());
}

duckdb::optional_ptr<duckdb::CatalogEntry> DatabaseEntry(
  duckdb::ClientContext& context, int64_t oid) {
  return FindDatabaseById(context, static_cast<duckdb::idx_t>(oid));
}

template<typename Key>
void DatabaseSizeFunction(duckdb::DataChunk& args,
                          duckdb::ExpressionState& state,
                          duckdb::Vector& result) {
  auto& context = state.GetContext();
  const auto& role = duckdb::Role(state);
  duckdb::UnaryExecutor::Execute<Key, int64_t>(
    args.data[0], result, args.size(), [&](Key key) -> int64_t {
      const auto entry = DatabaseEntry(context, key);
      duckdb::optional_ptr<duckdb::Catalog> database =
        entry &&
            (duckdb::Check<duckdb::AclMode::Connect>(context, role, *entry) ||
             duckdb::Check<duckdb::AclMode::Usage>(
               context, role,
               duckdb::PrivilegeTarget::Role(
                 duckdb::RoleCapability::ReadAllStats)))
          ? duckdb::Catalog::GetCatalogEntry(context, entry->name)
          : nullptr;
      if (!database) {
        const bool by_oid = std::is_same_v<Key, int64_t>;
        THROW_SQL_ERROR(ERR_CODE(by_oid ? ERRCODE_UNDEFINED_OBJECT
                                        : ERRCODE_UNDEFINED_DATABASE),
                        ERR_MSG("database ", KeyText(key), " does not exist"));
      }
      return static_cast<int64_t>(
        DatabaseStorageSize(context, *database, {}).bytes);
    });
}

duckdb::optional_ptr<duckdb::SchemaCatalogEntry> SchemaEntry(
  const Session& session, duckdb::string_t name) {
  auto schema = session.database->GetSchema(
    duckdb::NoCheck, *session.transaction, duckdb::Identifier{name.AsView()},
    duckdb::OnEntryNotFound::RETURN_NULL);
  return schema && Shown(session, *schema) ? schema : nullptr;
}

duckdb::optional_ptr<duckdb::SchemaCatalogEntry> SchemaEntry(
  const Session& session, int64_t oid) {
  return SchemaByOid(session, static_cast<uint64_t>(oid));
}

template<typename Key>
void SchemaSizeFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  duckdb::UnaryExecutor::Execute<Key, int64_t>(
    args.data[0], result, args.size(), [&](Key key) -> int64_t {
      const auto schema =
        session.database ? SchemaEntry(session, key) : nullptr;
      if (!schema) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                        ERR_MSG("schema ", KeyText(key), " does not exist"));
      }
      return static_cast<int64_t>(
        DatabaseStorageSize(*session.context, *session.database,
                            schema->name.GetIdentifierName())
          .bytes);
    });
}

duckdb::idx_t SessionTablespace(const Session& session) {
  const auto database =
    session.database
      ? FindDatabase(*session.context,
                     session.database->GetName().GetIdentifierName())
      : nullptr;
  return database ? database->Cast<duckdb::DatabaseEntry>().Tablespace()
                  : kPgDefaultTablespace;
}

int64_t TablespaceBytes(const Session& session,
                        const catalog::TablespaceCatalogEntry& tablespace) {
  if (tablespace.oid != SessionTablespace(session) &&
      !duckdb::Check<duckdb::AclMode::Usage>(
        *session.context, session.role,
        duckdb::PrivilegeTarget::Role(duckdb::RoleCapability::ReadAllStats))) {
    duckdb::Check<duckdb::AclMode::Create>(*session.context, session.role,
                                           tablespace)
      .Require();
  }
  if (tablespace.oid == kPgGlobalTablespace) {
    const auto* log = catalog::Transactions::Get().GetLog();
    return log ? static_cast<int64_t>(log->Size()) : 0;
  }
  if (tablespace.Directory().empty()) {
    return 0;
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  return static_cast<int64_t>(
    catalog::StorageBytes(catalog::StoreDirOf(tablespace.Directory())));
}

template<typename Key>
void TablespaceSizeFunction(duckdb::DataChunk& args,
                            duckdb::ExpressionState& state,
                            duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  auto& cluster = catalog::ClusterOf(*session.context);
  const auto transaction = cluster.GetCatalogTransaction(*session.context);
  duckdb::UnaryExecutor::Execute<Key, int64_t>(
    args.data[0], result, args.size(), [&](Key key) {
      if constexpr (std::is_same_v<Key, duckdb::string_t>) {
        return TablespaceBytes(
          session,
          cluster.Tablespace(transaction, duckdb::Identifier{key.AsView()}));
      } else {
        return TablespaceBytes(
          session,
          cluster.Tablespace(transaction, static_cast<duckdb::idx_t>(key)));
      }
    });
}

void TablespaceLocationFunction(duckdb::DataChunk& args,
                                duckdb::ExpressionState& state,
                                duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  auto& cluster = catalog::ClusterOf(*session.context);
  const auto transaction = cluster.GetCatalogTransaction(*session.context);
  duckdb::UnaryExecutor::Execute<int64_t, duckdb::string_t>(
    args.data[0], result, args.size(),
    [&](int64_t oid) -> std::optional<duckdb::string_t> {
      const auto tablespace = cluster.FindIn<catalog::TablespaceCatalogEntry>(
        transaction, oid == 0 ? SessionTablespace(session)
                              : static_cast<duckdb::idx_t>(oid));
      if (!tablespace) {
        return std::nullopt;
      }
      return duckdb::StringVector::AddString(result, tablespace->Location());
    });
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

void SizeBytesFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                       duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, int64_t>(
    args.data[0], result, args.size(),
    [](duckdb::string_t text) { return SizeBytes(text.AsView()); });
}

absl::int128 Magnitude(absl::int128 value) {
  return value < 0 ? -value : value;
}

std::string SizePretty(absl::int128 size) {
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

void SizePrettyFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                        duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<int64_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](int64_t size) {
      return duckdb::StringVector::AddString(result, SizePretty(size));
    });
}

template<typename T>
void DecimalSizePrettyFunction(duckdb::DataChunk& args,
                               duckdb::ExpressionState&,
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
      return duckdb::StringVector::AddString(result, SizePretty(integral));
    });
}

std::unique_ptr<duckdb::FunctionData> BindDecimalSizePretty(
  duckdb::BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  uint8_t width;
  uint8_t scale;
  input.GetArguments()[0]->GetReturnType().GetDecimalProperties(width, scale);
  const auto type = duckdb::LogicalType::DECIMAL(width, scale);
  function.GetArguments()[0] = type;
  switch (type.InternalType()) {
    case duckdb::PhysicalType::INT16:
      function.SetFunctionCallback(DecimalSizePrettyFunction<int16_t>);
      break;
    case duckdb::PhysicalType::INT32:
      function.SetFunctionCallback(DecimalSizePrettyFunction<int32_t>);
      break;
    case duckdb::PhysicalType::INT64:
      function.SetFunctionCallback(DecimalSizePrettyFunction<int64_t>);
      break;
    default:
      function.SetFunctionCallback(
        DecimalSizePrettyFunction<duckdb::hugeint_t>);
      break;
  }
  return nullptr;
}

}  // namespace

void RegisterDbsizeFunctions(duckdb::BuiltinFunctions& loader) {
  const auto regclass = irs::pg::REGCLASS();
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto int8 = duckdb::LogicalType::BIGINT;
  const std::string_view pg_catalog = irs::StaticStrings::kPgCatalogSchema;
  const auto stability = duckdb::FunctionStability::VOLATILE;

  duckdb::ScalarFunction relation_fork{
    {regclass, text}, int8, RelationForkBytesFunction};
  relation_fork.SetFallible();
  RegisterScalar(loader, pg_catalog, "pg_relation_size", stability, InitSession,
                 {duckdb::ScalarFunction{
                    {regclass}, int8, RelationBytesFunction<true, false>},
                  relation_fork});
  RegisterScalar(loader, pg_catalog, "pg_table_size", stability, InitSession,
                 {duckdb::ScalarFunction{
                   {regclass}, int8, RelationBytesFunction<true, false>}});
  RegisterScalar(loader, pg_catalog, "pg_total_relation_size", stability,
                 InitSession,
                 {duckdb::ScalarFunction{
                   {regclass}, int8, RelationBytesFunction<true, true>}});
  RegisterScalar(loader, pg_catalog, "pg_indexes_size", stability, InitSession,
                 {duckdb::ScalarFunction{
                   {regclass}, int8, RelationBytesFunction<false, true>}});
  duckdb::ScalarFunction database_by_name{
    {text}, int8, DatabaseSizeFunction<duckdb::string_t>};
  database_by_name.SetFallible();
  duckdb::ScalarFunction database_by_oid{
    {int8}, int8, DatabaseSizeFunction<int64_t>};
  database_by_oid.SetFallible();
  RegisterScalar(loader, pg_catalog, "pg_database_size", stability, nullptr,
                 {database_by_name, database_by_oid});
  duckdb::ScalarFunction schema_by_name{
    {text}, int8, SchemaSizeFunction<duckdb::string_t>};
  schema_by_name.SetFallible();
  duckdb::ScalarFunction schema_by_oid{
    {int8}, int8, SchemaSizeFunction<int64_t>};
  schema_by_oid.SetFallible();
  RegisterScalar(loader, pg_catalog, "pg_schema_size", stability, InitSession,
                 {schema_by_name, schema_by_oid});

  duckdb::ScalarFunction size_bytes{{text}, int8, SizeBytesFunction};
  size_bytes.SetFallible();
  RegisterScalar(loader, pg_catalog, "pg_size_bytes",
                 duckdb::FunctionStability::CONSISTENT, nullptr, {size_bytes});
  RegisterScalar(loader, pg_catalog, "pg_size_pretty",
                 duckdb::FunctionStability::CONSISTENT, nullptr,
                 {duckdb::ScalarFunction{{int8}, text, SizePrettyFunction},
                  duckdb::ScalarFunction{
                    {duckdb::LogicalType{duckdb::LogicalTypeId::DECIMAL}},
                    text,
                    nullptr,
                    BindDecimalSizePretty}});
  duckdb::ScalarFunction tablespace_by_oid{
    {OID()}, int8, TablespaceSizeFunction<int64_t>};
  tablespace_by_oid.SetFallible();
  duckdb::ScalarFunction tablespace_by_name{
    {text}, int8, TablespaceSizeFunction<duckdb::string_t>};
  tablespace_by_name.SetFallible();
  RegisterScalar(loader, pg_catalog, "pg_tablespace_size", stability,
                 InitSession, {tablespace_by_oid, tablespace_by_name});
  RegisterScalar(
    loader, pg_catalog, "pg_tablespace_location",
    duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY, InitSession,
    {duckdb::ScalarFunction{{OID()}, text, TablespaceLocationFunction}});
}

}  // namespace sdb::pg
