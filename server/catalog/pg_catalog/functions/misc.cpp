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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <compare>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/data.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "iresearch/utils/icu/utf8_character_utils.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/system/builtin.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/catalog/system/types.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/formats/encoding/names.hpp"
#include "server/function/types/time_zone.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/session/connection_context.hpp"

using irs::pg::OID;
using irs::pg::RegKind;
using irs::pg::REGTYPE;
using sdb::catalog::Kind;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

OutText UserName(const Session& session, int64_t oid) {
  const auto name = RoleName(session.View(), static_cast<uint64_t>(oid));
  return name.empty() ? OutText{absl::StrCat("unknown (OID=", oid, ")")}
                      : OutText{name};
}

std::optional<std::string> SerialSequence(const Session& session,
                                          std::string_view table,
                                          std::string_view column) {
  const auto relation =
    FindRelation(session, *RegIn(session, RegKind::Class, table, nullptr));
  if (!relation) {
    return std::nullopt;
  }
  const auto attribute = FindAttribute(session, relation, column);
  if (!attribute) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("column \"", column, "\" of relation \"",
                            NameOf(relation), "\" does not exist"));
  }
  if (relation.key || relation.object->header.kind != Kind::Table) {
    return std::nullopt;
  }
  const auto& version = session.View().VersionOf(relation.object->header.oid);
  std::optional<std::string> name;
  version.ForEachReference(
    *attribute, Kind::Sequence, [&](const catalog::ReferenceKey& key) {
      const auto& sequence = *version.Find(key.object);
      if (!name && session.Sees(sequence)) {
        name = QualifiedOutName(session, version.SchemaOf(sequence),
                                sequence.header.name);
      }
    });
  return name;
}

constexpr int32_t kAllUpdateEvents = (1 << 2) | (1 << 3) | (1 << 4);

int32_t UpdatableEvents(const Session& session, uint64_t oid, bool) {
  return FindShown(session, oid, Kind::Table) ? kAllUpdateEvents : 0;
}

bool IsColumnUpdatable(const Session& session, uint64_t oid, int16_t attnum,
                       bool) {
  return attnum > 0 && FindShown(session, oid, Kind::Table);
}

int64_t TemporarySchema(const Session& session) {
  return session.View().TemporarySchema();
}

template<bool Nulls>
void CountFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                   duckdb::Vector& result) {
  std::vector<duckdb::VectorValidityIterator> columns;
  columns.reserve(args.ColumnCount());
  for (const auto& vector : args.data) {
    columns.emplace_back(vector);
  }
  auto out = duckdb::FlatVector::Writer<int32_t>(result, args.size());
  for (duckdb::idx_t row = 0; row < args.size(); row++) {
    out.WriteValue(static_cast<int32_t>(absl::c_count_if(
      columns, [&](const duckdb::VectorValidityIterator& validity) {
        return validity.IsValid(row) != Nulls;
      })));
  }
}

template<bool Nulls>
duckdb::ScalarFunction CountArguments() {
  const duckdb::LogicalType any{duckdb::LogicalType::ANY};
  duckdb::ScalarFunction function{
    {any}, duckdb::LogicalType::INTEGER, CountFunction<Nulls>};
  function.GetSignature().AddArgs("args", any).AddKwargs("kwargs", any);
  function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

duckdb::Value TypeofValue(const duckdb::LogicalType& type) {
  return duckdb::Value::BIGINT(irs::pg::CatalogTypeOid(type))
    .WithType(REGTYPE());
}

std::unique_ptr<duckdb::Expression> BindTypeof(
  duckdb::FunctionBindExpressionInput& input) {
  auto& argument = *input.children[0];
  if (argument.IsVolatile() || argument.HasSubquery()) {
    return nullptr;
  }
  return std::make_unique<duckdb::BoundConstantExpression>(
    TypeofValue(argument.GetReturnType()));
}

void TypeofFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  result.Reference(TypeofValue(args.data[0].GetType()),
                   duckdb::count_t(args.size()));
}

duckdb::ScalarFunction Typeof() {
  duckdb::ScalarFunction function{
    {duckdb::LogicalType::ANY}, REGTYPE(), TypeofFunction};
  function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  function.SetBindExpressionCallback(BindTypeof);
  return function;
}

std::optional<uint64_t> BaseType(const Session& session, uint64_t oid) {
  if (!TypeExists(session, oid)) {
    return std::nullopt;
  }
  while (true) {
    if (const auto* builtin = FindBuiltinType(static_cast<int64_t>(oid))) {
      if (builtin->type != 'd') {
        return oid;
      }
      oid = static_cast<uint64_t>(builtin->basetype);
      continue;
    }
    const auto& object = session.View().Find(static_cast<Oid>(oid));
    if (!object || !HasBaseType(*object)) {
      return oid;
    }
    oid = irs::pg::CatalogTypeOid(object->As<catalog::TypeDefinition>().type);
  }
}

std::unique_ptr<duckdb::Expression> BindCollationFor(
  duckdb::FunctionBindExpressionInput& input) {
  const auto& type = input.children[0]->GetReturnType();
  duckdb::Value collation{duckdb::LogicalType::VARCHAR};
  if (type.id() != duckdb::LogicalTypeId::SQLNULL) {
    const auto session = MakeSession(&input.context);
    const auto oid = DescribeColumnType(type).collation;
    if (oid == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("collations are not supported by type ",
                              pg::AsView(FormatTypeOut(session, type))));
    }
    collation = duckdb::Value{pg::AsView(
      RegOut(session, RegKind::Collation, static_cast<uint64_t>(oid)))};
  }
  return std::make_unique<duckdb::BoundConstantExpression>(
    std::move(collation));
}

duckdb::ScalarFunction CollationFor() {
  duckdb::ScalarFunction function{
    {duckdb::LogicalType::ANY}, duckdb::LogicalType::VARCHAR, nullptr};
  function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  function.SetBindExpressionCallback(BindCollationFor);
  return function;
}

std::optional<uint64_t> ReplicaIdentityIndex(const Session& session,
                                             int64_t oid) {
  const auto relation = FindRelation(session, static_cast<uint64_t>(oid));
  if (!relation) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("could not open relation with OID ", oid));
  }
  const auto kind = relation.object->header.kind;
  if (relation.key || kind == Kind::Index || kind == Kind::Type) {
    catalog::ThrowCannotOpen(NameOf(relation),
                             relation.key ? Kind::Index : kind);
  }
  const auto* table = relation.object->If<catalog::TableDefinition>();
  const auto* key = table ? connector::PrimaryKeyOf(*table) : nullptr;
  return key ? std::optional<uint64_t>{key->index} : std::nullopt;
}

void SettingFlagsFunction(duckdb::DataChunk& args,
                          duckdb::ExpressionState& state,
                          duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto writer =
    duckdb::FlatVector::Writer<duckdb::VectorListType<duckdb::string_t>>(
      result, args.size());
  for (const auto name : args.data[0].Values<duckdb::string_t>()) {
    duckdb::Value value;
    if (name.IsValid() && ConnectionContext::Get(context).TryGetCurrentSetting(
                            name.GetValue().AsView(), value)) {
      writer.WriteList(0);
    } else {
      writer.WriteNull();
    }
  }
}

struct Placed {
  auto operator<=>(const Placed&) const = default;

  duckdb::idx_t tablespace = 0;
  Oid database = 0;
};

std::vector<Placed> PlacedDatabases(const catalog::CatalogVersion& stored) {
  std::vector<Placed> placed;
  stored.ForEach([&](const catalog::ObjectPtr& object) {
    const auto add = [&](duckdb::idx_t tablespace) {
      if (tablespace != 0) {
        placed.emplace_back(tablespace, stored.PlaceOf(*object));
      }
    };
    if (const auto* database = object->If<catalog::DatabaseDefinition>()) {
      add(TablespaceOf(*database));
    } else if (const auto* table = object->If<catalog::TableDefinition>()) {
      add(table->tablespace);
    } else if (const auto* index = object->If<catalog::IndexDefinition>()) {
      add(index->tablespace);
    }
  });
  absl::c_sort(placed);
  const auto repeated = std::ranges::unique(placed);
  placed.erase(repeated.begin(), repeated.end());
  return placed;
}

std::unique_ptr<duckdb::FunctionData> BindTablespaceDatabases(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  names = {"pg_tablespace_databases"};
  types = {OID()};
  return std::make_unique<duckdb::TableFunctionData>();
}

void LoadTablespaceDatabases(duckdb::ClientContext& context,
                             duckdb::DataChunk& input,
                             std::vector<int64_t>& rows) {
  const auto session = MakeSession(&context);
  const auto& view = session.View();
  const auto placed = PlacedDatabases(view.Stored());
  for (const auto oid : input.data[0].ValidValues<int64_t>()) {
    const auto tablespace = static_cast<uint64_t>(oid.GetValue());
    const bool global = tablespace == kPgGlobalTablespace;
    if (global || !FindShown(session, tablespace, Kind::Tablespace)) {
      ConnectionContext::Get(context).AddNotice(SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_WARNING),
        ERR_MSG(global
                  ? std::string{"global tablespace never has databases"}
                  : absl::StrCat(oid.GetValue(), " is not a tablespace OID"))));
      continue;
    }
    for (auto it =
           absl::c_lower_bound(placed, Placed{.tablespace = tablespace});
         it != placed.end() && it->tablespace == tablespace; ++it) {
      if (session.Sees(view.Get(it->database))) {
        rows.emplace_back(it->database);
      }
    }
  }
  absl::c_sort(rows);
}

void WriteTablespaceDatabases(std::span<const int64_t> rows,
                              duckdb::DataChunk& output) {
  auto writer =
    duckdb::FlatVector::Writer<int64_t>(output.data[0], rows.size());
  for (const auto oid : rows) {
    writer.WriteValue(oid);
  }
}

std::string_view UnicodeVersion() {
  const std::string_view version = duckdb::text::text_unicode_version;
  return version.substr(0, version.find('.', version.find('.') + 1));
}

bool IsUnicodeAssigned(std::string_view text) {
  for (size_t pos = 0; pos < text.size();) {
    uint32_t codepoint = 0;
    const auto length = irs::utf8_utils::DecodeWellFormed(
      text.data() + pos, text.size() - pos, codepoint);
    if (length == 0 || irs::utf8_utils::CharGeneralCategory(codepoint) ==
                         irs::utf8_utils::GeneralCategory('C', 'n')) {
      return false;
    }
    pos += length;
  }
  return true;
}

constexpr std::string_view kLogFormats[] = {"stderr", "csvlog", "jsonlog"};

void CurrentLogfileFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                            duckdb::Vector& result) {
  if (args.ColumnCount() != 0) {
    for (const auto format : args.data[0].ValidValues<duckdb::string_t>()) {
      if (!absl::c_linear_search(kLogFormats, format.GetValue().AsView())) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("log format \"", format.GetValue().AsView(),
                  "\" is not supported"),
          ERR_HINT("The supported log formats are \"stderr\", \"csvlog\", "
                   "and \"jsonlog\"."));
      }
    }
  }
  duckdb::ConstantVector::SetNull(result, duckdb::count_t(args.size()));
}

duckdb::ScalarFunction CurrentLogfile(
  std::vector<duckdb::LogicalType> arguments) {
  duckdb::ScalarFunction function{
    std::move(arguments), duckdb::LogicalType::VARCHAR, CurrentLogfileFunction};
  function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

[[noreturn]] void ThrowMissing(std::string_view noun, int64_t oid) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG(noun, " with OID ", oid, " does not exist"));
}

std::optional<std::string_view> CollationVersion(int64_t oid) {
  if (!FindBuiltinCollation(oid)) {
    ThrowMissing("collation", oid);
  }
  return std::nullopt;
}

std::optional<std::string_view> DatabaseCollationVersion(const Session& session,
                                                         int64_t oid) {
  if (!FindShown(session, static_cast<uint64_t>(oid), Kind::Database)) {
    ThrowMissing("database", oid);
  }
  return std::nullopt;
}

duckdb::Value TransactionId(const Session& session) {
  return duckdb::Value::UBIGINT(
    ConnectionContext::Get(*session.context).Transaction().Id());
}

int32_t TransactionAge(const Session& session, uint64_t id) {
  constexpr uint64_t kFirstNormal = 3;
  const auto now = ConnectionContext::Get(*session.context).Transaction().Id();
  return id < kFirstNormal ? 0 : static_cast<int32_t>(now - id);
}

int32_t MultixactAge(uint64_t id) {
  constexpr uint64_t kNext = 1;
  return id == 0 ? 0 : static_cast<int32_t>(kNext - id);
}

void NotSupportedFunction(duckdb::DataChunk&, duckdb::ExpressionState&,
                          duckdb::Vector&) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Function is not supported in SereneDB"));
}

[[noreturn]] void ThrowInvalidExtensionName(std::string_view name,
                                            std::string_view detail) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("invalid extension name: \"", name, "\""),
                  ERR_DETAIL(detail));
}

std::unique_ptr<duckdb::FunctionData> BindExtensionUpdatePaths(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  names = {"source", "target", "path"};
  types.assign(names.size(), duckdb::LogicalType::VARCHAR);
  return std::make_unique<duckdb::TableFunctionData>();
}

duckdb::OperatorResultType ExtensionUpdatePaths(duckdb::ExecutionContext&,
                                                duckdb::TableFunctionInput&,
                                                duckdb::DataChunk& input,
                                                duckdb::DataChunk& output) {
  for (const auto value : input.data[0].ValidValues<duckdb::string_t>()) {
    const auto name = value.GetValue().AsView();
    if (name.empty()) {
      ThrowInvalidExtensionName(name, "Extension names must not be empty.");
    }
    if (absl::StrContains(name, "--")) {
      ThrowInvalidExtensionName(name,
                                "Extension names must not contain \"--\".");
    }
    if (name.front() == '-' || name.back() == '-') {
      ThrowInvalidExtensionName(
        name, "Extension names must not begin or end with \"-\".");
    }
    if (absl::StrContains(name, '/')) {
      ThrowInvalidExtensionName(
        name,
        "Extension names must not contain directory separator characters.");
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("extension \"", name, "\" is not available"),
                    ERR_HINT("The extension must first be installed on the "
                             "system where PostgreSQL is running."));
  }
  output.SetCardinalityUnsafe(0);
  return duckdb::OperatorResultType::NEED_MORE_INPUT;
}

struct AbbreviationsState final : duckdb::GlobalTableFunctionState {
  int64_t now_millis = 0;
  size_t next = 0;
};

std::unique_ptr<duckdb::FunctionData> BindAbbreviations(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  names = {"abbrev", "utc_offset", "is_dst"};
  types = {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::INTERVAL,
           duckdb::LogicalType::BOOLEAN};
  return std::make_unique<duckdb::TableFunctionData>();
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitAbbreviations(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput&) {
  auto state = std::make_unique<AbbreviationsState>();
  state->now_millis = duckdb::Timestamp::GetEpochMs(
    duckdb::timestamp_t{ConnectionContext::Get(context).Transaction().Start()});
  return state;
}

void ScanAbbreviations(duckdb::ClientContext&,
                       duckdb::TableFunctionInput& input,
                       duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<AbbreviationsState>(*input.global_state);
  const auto abbreviations = irs::pg::TimeZoneAbbreviations();
  const auto count =
    std::min<size_t>(abbreviations.size() - state.next, STANDARD_VECTOR_SIZE);
  auto names =
    duckdb::FlatVector::Writer<duckdb::string_t>(output.data[0], count);
  auto offsets =
    duckdb::FlatVector::Writer<duckdb::interval_t>(output.data[1], count);
  auto daylight = duckdb::FlatVector::Writer<bool>(output.data[2], count);
  for (const auto& configured : abbreviations.subspan(state.next, count)) {
    const auto& abbreviation = configured.abbreviation;
    int64_t seconds = abbreviation.utc_offset;
    bool is_dst = configured.is_dst;
    if (!abbreviation.zone.empty()) {
      const auto zone =
        duckdb::datetime::TimeZone::TryCreate(abbreviation.zone);
      SDB_ENSURE(zone);
      int32_t raw = 0;
      int32_t dst = 0;
      zone->GetOffset(state.now_millis, raw, dst);
      seconds = (raw + dst) / duckdb::Interval::MSECS_PER_SEC;
      is_dst = dst != 0;
    }
    names.WriteValue(duckdb::string_t{abbreviation.name});
    offsets.WriteValue(
      duckdb::Interval::FromMicro(seconds * duckdb::Interval::MICROS_PER_SEC));
    daylight.WriteValue(is_dst);
  }
  state.next += count;
  output.SetCardinalityUnsafe(count);
}

}  // namespace

void RegisterMiscFunctions(duckdb::BuiltinFunctions& loader) {
  using enum duckdb::FunctionStability;
  const auto oid = OID();
  const auto regclass = irs::pg::REGCLASS();
  const auto name = irs::pg::NAME();
  const auto xid = irs::pg::XID();
  const auto xid8 = irs::pg::XID8();
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto boolean = duckdb::LogicalType::BOOLEAN;
  const auto int2 = duckdb::LogicalType::SMALLINT;
  const auto int4 = duckdb::LogicalType::INTEGER;
  const auto any = duckdb::LogicalType::ANY;

  RegisterScalars(
    loader,
    {
      {"pg_table_is_visible", Scalar<&RelationIsVisible>({oid}, boolean)},
      {"pg_type_is_visible", Scalar<&TypeIsVisible>({oid}, boolean)},
      {"pg_function_is_visible", Scalar<&FunctionIsVisible>({oid}, boolean)},
      {"pg_collation_is_visible", Scalar<&CollationIsVisible>({oid}, boolean)},
      {"pg_ts_dict_is_visible", Scalar<&DictionaryIsVisible>({oid}, boolean)},
      {"pg_my_temp_schema", Scalar<&TemporarySchema>({}, oid)},
      {"pg_is_other_temp_schema",
       Scalar<&IsOtherTemporarySchema>({oid}, boolean)},
      {"pg_get_userbyid", Scalar<&UserName>({oid}, name)},
      {.name = "pg_get_serial_sequence",
       .function = Scalar<&SerialSequence>({text, text}, text),
       .fallible = true},
      {"pg_relation_is_updatable",
       Scalar<&UpdatableEvents>({regclass, boolean}, int4)},
      {"pg_column_is_updatable",
       Scalar<&IsColumnUpdatable>({regclass, int2, boolean}, boolean)},
      {.name = "pg_get_replica_identity_index",
       .function = Scalar<&ReplicaIdentityIndex>({regclass}, regclass),
       .fallible = true},
      {"pg_encoding_to_char", Scalar<&irs::pg::EncodingName>({int4}, name)},
      {"pg_char_to_encoding", Scalar<&irs::pg::EncodingId>({text}, int4)},
      {"pg_encoding_max_length",
       Scalar<&irs::pg::EncodingMaxLength>({int4}, int4), CONSISTENT},
      {"unicode_version", Scalar<&UnicodeVersion>({}, text), CONSISTENT},
      {"icu_unicode_version", Scalar<&UnicodeVersion>({}, text), CONSISTENT},
      {"unicode_assigned", Scalar<&IsUnicodeAssigned>({text}, boolean),
       CONSISTENT},
      {"num_nulls", CountArguments<true>(), CONSISTENT},
      {"num_nonnulls", CountArguments<false>(), CONSISTENT},
      {"pg_typeof", Typeof()},
      {"pg_basetype", Scalar<&BaseType>({REGTYPE()}, REGTYPE())},
      {"pg_collation_for", CollationFor()},
      {.name = "pg_collation_actual_version",
       .function = Scalar<&CollationVersion>({oid}, text),
       .stability = VOLATILE,
       .fallible = true},
      {.name = "pg_database_collation_actual_version",
       .function = Scalar<&DatabaseCollationVersion>({oid}, text),
       .stability = VOLATILE,
       .fallible = true},
      {"pg_settings_get_flags",
       duckdb::ScalarFunction{
         {text}, duckdb::LogicalType::LIST(text), SettingFlagsFunction}},
      {"pg_current_logfile", CurrentLogfile({}), VOLATILE},
      {.name = "pg_current_logfile",
       .function = CurrentLogfile({text}),
       .stability = VOLATILE,
       .fallible = true},
      {"pg_current_xact_id", Scalar<&TransactionId>({}, xid8)},
      {"age", Scalar<&TransactionAge>({xid}, int4)},
      {"mxid_age", Scalar<&MultixactAge>({xid}, int4)},
      {.name = "pg_xact_status",
       .function = duckdb::ScalarFunction{{xid8}, text, NotSupportedFunction},
       .stability = VOLATILE,
       .fallible = true},
      {"pg_column_compression", NullScalar({any}, text)},
      {"pg_column_toast_chunk_id", NullScalar({any}, oid)},
    });

  duckdb::TableFunction tablespace_databases{
    "pg_tablespace_databases", {oid},   nullptr,
    BindTablespaceDatabases,   nullptr, InitRows<int64_t>};
  tablespace_databases.in_out_function =
    RowsInOut<int64_t, &LoadTablespaceDatabases, &WriteTablespaceDatabases>;
  loader.AddFunction(std::move(tablespace_databases));

  duckdb::TableFunction update_paths{
    "pg_extension_update_paths", {text}, nullptr, BindExtensionUpdatePaths};
  update_paths.in_out_function = ExtensionUpdatePaths;
  loader.AddFunction(std::move(update_paths));

  loader.AddFunction(duckdb::TableFunction{"pg_timezone_abbrevs_abbrevs",
                                           {},
                                           ScanAbbreviations,
                                           BindAbbreviations,
                                           InitAbbreviations});
}

}  // namespace sdb::pg
