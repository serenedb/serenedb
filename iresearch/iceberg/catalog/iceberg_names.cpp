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

#include "iresearch/iceberg/catalog/iceberg_names.hpp"

#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <initializer_list>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/path.hpp>
#include <iresearch/iceberg/catalog/iceberg_table.hpp>
#include <iresearch/iceberg/common/iceberg_utils.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/query_node.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/lookup.hpp"
#include "catalog/tree.hpp"

namespace sdb::remote {
namespace {

using catalog::AclMode;

const catalog::RemoteRelation* OfIceberg(const catalog::Relation& relation) {
  const auto* remote = std::get_if<catalog::RemoteRelation>(&relation);
  return remote && catalog::SourceKindOf(*remote->server).name == kIceberg
           ? remote
           : nullptr;
}

void RequireKind(const catalog::RemoteObject& object, catalog::RemoteKind kind,
                 std::string_view name) {
  if (object.kind != kind) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("\"", name, "\" is not a ",
              kind == catalog::RemoteKind::View ? "view" : "table"));
  }
}

[[noreturn]] void ThrowNotIceberg(const duckdb::TableFunctionBindInput& call,
                                  std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                  ERR_MSG("Cannot call ", call.table_function.GetName(),
                          " on non-iceberg ", what));
}

std::string ScannedBy(const catalog::Object& view, const std::string& name) {
  const std::string* location = nullptr;
  catalog::VisitTree(
    *view.As<catalog::ViewDefinition>().query,
    {
      .expression = [](const duckdb::ParsedExpression&) {},
      .relation =
        [&](const duckdb::TableRef& relation) {
          if (relation.type != duckdb::TableReferenceType::TABLE_FUNCTION) {
            return;
          }
          const auto& call = irs::utils::downCast<duckdb::FunctionExpression>(*irs::utils::downCast<duckdb::TableFunctionRef>(relation)
                               .function);
          const auto& arguments = call.GetArguments();
          if (call.FunctionName() != kIcebergScan || arguments.empty()) {
            return;
          }
          const auto& argument = arguments.front().GetExpression();
          if (argument.GetExpressionClass() !=
              duckdb::ExpressionClass::CONSTANT) {
            return;
          }
          const auto& literal =
            irs::utils::downCast<duckdb::ConstantExpression>(argument).GetLiteral();
          if (literal.kind == duckdb::LiteralKind::STRING) {
            location = &literal.text;
          }
        },
      .query = [](const duckdb::QueryNode&) {},
    });
  if (!location) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("view \"", name, "\" does not read an Iceberg table"));
  }
  return *location;
}

constexpr std::string_view kMetadata = "metadata";

std::string RootAbove(const std::string& metadata_file,
                      std::initializer_list<std::string_view> directories) {
  const auto path = duckdb::Path::FromString(metadata_file);
  const auto& parts = path.GetPathSegments();
  for (const auto directory : directories) {
    const std::vector<std::string_view> steps =
      absl::StrSplit(directory, '/', absl::SkipEmpty());
    if (parts.size() > steps.size() &&
        std::equal(steps.rbegin(), steps.rend(), parts.rbegin() + 1)) {
      return path.Parent(static_cast<int>(steps.size()) + 1).ToString();
    }
  }
  return path.Parent().ToString();
}

std::string RootOf(const std::string& metadata_file,
                   const duckdb::IcebergTableMetadata& metadata,
                   duckdb::FileSystem& files) {
  const auto recorded = metadata.GetMetadataPath(files);
  const auto own =
    duckdb::IcebergUtils::RelativeTo(metadata.GetLocation(), recorded)
      .value_or(kMetadata);
  return RootAbove(metadata_file, {own, kMetadata});
}

}  // namespace

const std::string& NameIn(const duckdb::TableFunctionBindInput& call) {
  const auto& name = call.inputs.front();
  if (name.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG(call.table_function.GetName(), ": the name must not be null"));
  }
  return duckdb::StringValue::Get(name);
}

catalog::RemoteRelation NamedIceberg(duckdb::TableFunctionBindInput& call,
                                     catalog::RemoteKind kind) {
  const auto& name = NameIn(call);
  const auto relation = call.binder->GetNamedRelation(name, AclMode::Select);
  const auto* found = OfIceberg(relation);
  if (!found) {
    ThrowNotIceberg(call, kind == catalog::RemoteKind::View ? "view" : "table");
  }
  RequireKind(*found->object, kind, name);
  if (!found->object->location.empty()) {
    call.binder->AllowLocation(found->object->location);
  }
  return *found;
}

IcebergSchemaName NamedIcebergSchema(duckdb::TableFunctionBindInput& call) {
  auto parts = duckdb::QualifiedName::SplitParts(NameIn(call));
  if (!parts) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
                    ERR_MSG("invalid name syntax"));
  }
  duckdb::QualifiedName name;
  if (parts->size() > 1) {
    name.place = std::move(parts->front());
    parts->erase(parts->begin());
  }
  name.name = duckdb::Identifier{absl::StrJoin(*parts, ".")};
  const auto& lookup = call.binder->GetLookup();
  const auto& schema = lookup.Get(catalog::NameSet::Schemas,
                                  {.name = name, .use = AclMode::Usage});
  const auto& place = lookup.View().Find(schema.header.parent);
  if (!place || place->header.kind != catalog::Kind::Server ||
      catalog::SourceKindOf(*place).name != kIceberg) {
    ThrowNotIceberg(call, "schema");
  }
  return {.server = place->header.oid, .schema = schema.header.name};
}

std::shared_ptr<duckdb::IcebergScanInfo> ScanInfoOf(
  const catalog::RemoteRelation& relation,
  const duckdb::IcebergOptions& options) {
  const auto& table = TableOf(*relation.object);
  auto info = std::make_shared<duckdb::IcebergScanInfo>(
    table.metadata->GetLocation(), table.metadata, options);
  info->table = relation.object;
  info->server = relation.server->header.oid;
  if (options.snapshot_lookup.IsLatest()) {
    info->pending = table.pending.get();
  }
  return info;
}

std::shared_ptr<duckdb::IcebergScanInfo> NamedScan(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& call,
  const std::string& name, const duckdb::IcebergOptions& options) {
  auto location = name;
  const auto parts = duckdb::QualifiedName::SplitParts(name);
  if (parts && parts->size() == 3) {
    if (const auto relation =
          call.binder->FindNamedRelation(name, AclMode::Select)) {
      if (const auto* found = OfIceberg(*relation)) {
        RequireKind(*found->object, catalog::RemoteKind::Table, name);
        call.binder->AllowLocation(found->object->location);
        return ScanInfoOf(*found, options);
      }
      const auto* local = std::get_if<catalog::LocalRelation>(&*relation);
      if (!local || local->object->header.kind != catalog::Kind::View) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                        ERR_MSG("Table ", name, " is not an Iceberg table"));
      }
      location = ScannedBy(*local->object, name);
    }
  }
  auto& files = duckdb::FileSystem::GetFileSystem(context);
  const auto file = duckdb::IcebergTableMetadata::GetMetaDataPath(
    context, location, files, options);
  auto metadata =
    ReadMetadata(context, file, options.metadata_compression_codec);
  const bool names_file = location == file;
  call.binder->AllowLocation(names_file ? RootAbove(file, {kMetadata})
                                        : location);
  if (options.allow_moved_paths && names_file) {
    location = RootOf(file, *metadata, files);
  }
  return std::make_shared<duckdb::IcebergScanInfo>(
    std::move(location), std::move(metadata), options);
}

}  // namespace sdb::remote
