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
#include <absl/hash/hash.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/oid.h"
#include "catalog/remote_files.h"
#include "catalog/source.h"
#include "iresearch/iceberg/catalog/iceberg_change.hpp"
#include "iresearch/iceberg/catalog/iceberg_layout.hpp"
#include "iresearch/iceberg/catalog/iceberg_names.hpp"
#include "iresearch/iceberg/catalog/iceberg_session.hpp"
#include "iresearch/iceberg/catalog/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/iceberg_writer.hpp"
#include "iresearch/iceberg/common/iceberg_file_scan.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_file_identity.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/execution/iceberg_files_job.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_reader.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::FileLayout;
using sdb::catalog::RemoteObject;
using sdb::catalog::RemoteSink;

constexpr std::string_view kName = "iceberg_rewrite_data_files";
constexpr std::string_view kTarget = "target_file_size_bytes";
constexpr std::string_view kSmallest = "min_file_size_bytes";
constexpr std::string_view kLargest = "max_file_size_bytes";
constexpr std::string_view kFewest = "min_input_files";
constexpr std::string_view kMost = "max_files_to_rewrite";
constexpr std::string_view kAll = "rewrite_all";
constexpr std::string_view kTargetProperties[] = {
  "write.parquet.target-file-size-bytes",
  "write.target-file-size-bytes",
};
constexpr int64_t kDefaultTarget = int64_t{512} << 20;
constexpr int64_t kLeastBytes = 100;

template<typename... Parts>
[[noreturn]] void Refuse(int code, const Parts&... parts) {
  THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG(kName, ": ", parts...));
}

int64_t AtLeast(int64_t least, std::string_view unit, std::string_view name,
                int64_t number) {
  if (number < least) {
    Refuse(ERRCODE_INVALID_PARAMETER_VALUE, "'", name, "' must be >= ", least,
           unit, ", got ", number);
  }
  return number;
}

int64_t BytesFrom(std::string_view name, std::string_view text) {
  return AtLeast(kLeastBytes, " bytes", name,
                 IcebergUtils::ParseBytes(name, text));
}

struct Options {
  explicit Options(const named_argument_map_t& given) {
    for (const auto& [name, value] : given) {
      if (value.IsNull()) {
        Refuse(ERRCODE_NULL_VALUE_NOT_ALLOWED, "'", name, "' cannot be NULL");
      }
      if (name == kAll) {
        all = BooleanValue::Get(value);
      } else if (name == kFewest || name == kMost) {
        (name == kMost ? most : fewest) =
          AtLeast(1, "", name, BigIntValue::Get(value));
      } else {
        (name == kTarget     ? target
         : name == kSmallest ? smallest
                             : largest) =
          value.type().id() == LogicalTypeId::VARCHAR
            ? BytesFrom(name, StringValue::Get(value))
            : AtLeast(kLeastBytes, " bytes", name,
                      BigIntValue::Get(
                        value.DefaultCastAs(LogicalType::BIGINT)));
      }
    }
    CheckSizes();
  }

  void Resolve(const IcebergTableMetadata& metadata) {
    for (const auto property : kTargetProperties) {
      const auto value = metadata.GetTableProperty(property);
      if (target == 0 && !value.empty()) {
        target = BytesFrom(property, value);
      }
    }
    target = target ? target : kDefaultTarget;
    smallest = smallest ? smallest : target / 4 * 3;
    largest = largest ? largest : target / 5 * 9;
    CheckSizes();
  }

  void CheckSizes() const {
    if (smallest != 0 && largest != 0 && smallest > largest) {
      Refuse(ERRCODE_INVALID_PARAMETER_VALUE, "'", kSmallest, "' (", smallest,
             ") must be <= '", kLargest, "' (", largest, ")");
    }
  }

  int64_t target = 0;
  int64_t smallest = 0;
  int64_t largest = 0;
  int64_t fewest = 5;
  int64_t most = std::numeric_limits<int64_t>::max();
  bool all = false;
};

struct Group {
  std::vector<const IcebergDataFile*> files;
  int64_t count = 0;
  int64_t bytes = 0;
};

struct PartitionHash {
  size_t operator()(std::span<const IcebergPartitionInfo> partition) const {
    size_t hash = 0;
    for (const auto& field : partition) {
      hash = absl::HashOf(hash, field.field_id, field.value.Hash());
    }
    return hash;
  }
};

struct PartitionEqual {
  bool operator()(std::span<const IcebergPartitionInfo> left,
                  std::span<const IcebergPartitionInfo> right) const {
    return absl::c_equal(left, right);
  }
};

struct Selection {
  std::vector<IcebergFileIdentity> files;
  int64_t bytes = 0;
};

Selection Select(const IcebergManifestList& manifests, int32_t spec,
                 const Options& options) {
  std::vector<Group> groups;
  irs::containers::FlatHashMap<std::span<const IcebergPartitionInfo>, size_t,
                               PartitionHash, PartitionEqual>
    places;
  for (const auto& manifest : manifests.GetManifestFilesConst()) {
    if (manifest.file.content != IcebergManifestContentType::DATA) {
      continue;
    }
    if (manifest.file.partition_spec_id != spec) {
      Refuse(ERRCODE_FEATURE_NOT_SUPPORTED,
             "table has data files written under partition spec ",
             manifest.file.partition_spec_id, " but current default spec is ",
             spec, "; partition spec evolution is not yet supported");
    }
    for (const auto& entry : manifest.GetManifestEntries()) {
      const auto& file = entry.data_file;
      const auto bytes = file.file_size_in_bytes;
      if (entry.status == IcebergManifestEntryStatusType::DELETED ||
          file.content != IcebergManifestEntryContentType::DATA ||
          (!options.all && bytes >= options.smallest &&
           bytes <= options.largest)) {
        continue;
      }
      const auto [it, added] =
        places.try_emplace(file.partition_info, groups.size());
      auto& group = added ? groups.emplace_back() : groups[it->second];
      ++group.count;
      group.bytes += bytes;
      if (static_cast<int64_t>(group.files.size()) < options.most) {
        group.files.push_back(&file);
      }
    }
  }
  Selection selected;
  for (const auto& group : groups) {
    if (!options.all && group.count < options.fewest &&
        (group.count < 2 || group.bytes < options.target)) {
      continue;
    }
    for (const auto* file : group.files) {
      if (static_cast<int64_t>(selected.files.size()) == options.most) {
        return selected;
      }
      selected.files.emplace_back(file->file_path);
      selected.bytes += file->file_size_in_bytes;
    }
  }
  return selected;
}

struct Rewrite {
  sdb::catalog::Oid server = 0;
  std::shared_ptr<const RemoteObject> table;
  Selection selected;
  int64_t target = 0;
  int64_t sequence_number = 0;
};

class RewriteSink final : public RemoteSink {
 public:
  RewriteSink(ClientContext& context, const Rewrite& rewrite)
    : _context{context}, _rewrite{rewrite} {}

  void Written(DataChunk& written) final {
    const auto& table = *_rewrite.table;
    sdb::remote::AddWrittenFiles(_context,
                                 *sdb::remote::TableOf(table).metadata,
                                 table.path.back(), written, _files.data);
  }

  uint64_t Finish() final {
    const auto added = _files.data.size();
    for (auto& entry : _files.data) {
      entry.SetSequenceNumber(_rewrite.sequence_number);
    }
    _files.replaced = _rewrite.selected.files;
    sdb::remote::IcebergCall iceberg{_context, _rewrite.server};
    iceberg.session.ChangeTable(
      iceberg.call, *_rewrite.table, [&](sdb::remote::IcebergChange& change) {
        change.AddRows(_context, IcebergSnapshotOperationType::REPLACE,
                       std::move(_files));
      });
    return added;
  }

 private:
  ClientContext& _context;
  const Rewrite& _rewrite;
  sdb::remote::IcebergFiles _files;
};

class RewriteJob final : public sdb::remote::IcebergFilesJob {
 public:
  explicit RewriteJob(Rewrite rewrite) : _rewrite{std::move(rewrite)} {}

  std::string_view Name() const noexcept final {
    return "ICEBERG_REWRITE_DATA_FILES";
  }
  InsertionOrderPreservingMap<std::string> Shown() const final {
    InsertionOrderPreservingMap<std::string> shown;
    shown["Selected Files"] = absl::StrCat(_rewrite.selected.files.size());
    return shown;
  }
  std::unique_ptr<FileLayout> Layout(ClientContext& context) const final {
    auto layout = sdb::remote::LayoutOf(
      context, *sdb::remote::TableOf(*_rewrite.table).metadata, false);
    const auto target = static_cast<idx_t>(_rewrite.target);
    layout->file_bytes = target;
    if (layout->group_bytes.IsValid()) {
      layout->group_bytes = std::min(layout->group_bytes.GetIndex(), target);
    }
    return layout;
  }
  std::unique_ptr<RemoteSink> Open(ClientContext& context) const final {
    return std::make_unique<RewriteSink>(context, _rewrite);
  }
  std::vector<int64_t> Answer(uint64_t added) const final {
    return {static_cast<int64_t>(_rewrite.selected.files.size()),
            static_cast<int64_t>(added), _rewrite.selected.bytes};
  }

 private:
  const Rewrite _rewrite;
};

void CheckTable(const RemoteObject& object) {
  const auto& table = sdb::remote::TableOf(object);
  const auto format = table.metadata->iceberg_version;
  if (format < 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(kName, " on Iceberg V", format, " tables"));
  }
  if (format > 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(kName, " does not yet support V", format,
                            " tables"));
  }
  if (table.changed) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("cannot rewrite the files of table \"", object.path.back(),
              "\" because this transaction has changed it"));
  }
}

BoundStatement ScanFiles(ClientContext& context, Binder& binder,
                         const sdb::catalog::RemoteRelation& table,
                         std::span<const IcebergFileIdentity> files) {
  auto info = sdb::remote::ScanInfoOf(table, {});
  info->only_files.reserve(files.size());
  for (const auto& file : files) {
    info->only_files.insert(file.file_path);
  }
  IcebergFileScan scan{context,
                       sdb::remote::kIcebergScan,
                       sdb::remote::kIcebergScan,
                       Value{table.object->location},
                       std::move(info),
                       IcebergMultiFileReader::CreateInstance};
  auto get = std::make_unique<LogicalGet>(
    binder.GenerateTableIndex(), std::move(scan.function),
    std::move(scan.bind_data), scan.types, scan.names);
  for (idx_t i = 0; i != scan.types.size(); ++i) {
    get->AddColumnId(i);
  }
  return {
    .plan = std::move(get),
    .types = std::move(scan.types),
    .names = std::move(scan.names),
  };
}

std::unique_ptr<LogicalOperator> Bind(ClientContext& context,
                                      TableFunctionBindInput& input,
                                      TableIndex index,
                                      std::vector<Identifier>& names) {
  names = {"rewritten_data_files", "added_data_files", "rewritten_bytes"};
  Options options{input.named_parameters};
  auto& binder = *input.binder;
  const auto table =
    sdb::remote::NamedIceberg(input, sdb::catalog::RemoteKind::Table);
  CheckTable(*table.object);
  const auto& metadata = *sdb::remote::TableOf(*table.object).metadata;
  options.Resolve(metadata);
  binder.GetStatementProperties().Writes(table.server->header.oid);
  binder.SetAlwaysRequireRebind();

  Rewrite rewrite{
    .server = table.server->header.oid,
    .table = table.object,
    .target = options.target,
  };
  if (const auto snapshot = metadata.GetLatestSnapshot()) {
    rewrite.sequence_number = *snapshot->sequence_number;
    const auto manifests = IcebergManifestList::Load(
      metadata.GetLocation(), metadata,
      {.snapshot = snapshot, .schema_id = metadata.GetCurrentSchemaId()},
      context, {});
    rewrite.selected = Select(*manifests, metadata.default_spec_id, options);
  }
  if (rewrite.selected.files.empty()) {
    return sdb::remote::PlanIcebergFiles(
      index, std::make_shared<RewriteJob>(std::move(rewrite)));
  }
  auto rows = ScanFiles(context, binder, table, rewrite.selected.files);
  return sdb::remote::PlanIcebergFiles(
    context, index, std::make_shared<RewriteJob>(std::move(rewrite)),
    std::move(rows), metadata.GetLatestSchema());
}

}  // namespace

void AddIcebergRewriteDataFiles(BuiltinFunctions& loader) {
  TableFunction function{
    kName,
    FunctionSignature{}
      .AddPositionalOnly("table_name", LogicalType::VARCHAR)
      .WithTypedKwargs("options",
                       [](TypedKwargs& options) {
                         options.Add(kTarget, LogicalType::ANY)
                           .Add(kSmallest, LogicalType::ANY)
                           .Add(kLargest, LogicalType::ANY)
                           .Add(kFewest, LogicalType::BIGINT)
                           .Add(kMost, LogicalType::BIGINT)
                           .Add(kAll, LogicalType::BOOLEAN);
                       }),
    nullptr};
  function.bind_operator = Bind;
  loader.AddFunction(std::move(function));
}

}  // namespace duckdb
