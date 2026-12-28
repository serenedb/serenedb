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

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/oid.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/reference.hpp"
#include "server/planner/operator/get.hpp"
#include "server/remote/source.hpp"

namespace duckdb {

class MultiFileList;
struct MultiFileOptions;

}  // namespace duckdb
namespace sdb::connector {

struct ExternalKeyColumn {
  std::string name;
  uint32_t source_index = 0;
  duckdb::LogicalType type;
};

// How a view-backed index identifies a source row, and therefore what its
// generated pk column carries.
enum class PkSpec : uint8_t {
  FileRowNumber,
  FileIndexPlusRowNumber,
  FileOffset,
  FileIndexPlusOffset,
  ExternalRowId,
  ExternalColumnKey,
};

// The multi-file pk specs: the key carries a file index, so the index
// decomposes per source file and can refresh one file at a time.
constexpr bool IsGlobPK(PkSpec spec) noexcept {
  switch (spec) {
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileIndexPlusOffset:
      return true;
    case PkSpec::FileRowNumber:
    case PkSpec::FileOffset:
    case PkSpec::ExternalRowId:
    case PkSpec::ExternalColumnKey:
      return false;
  }
}

// Row identity supplied by the remote engine rather than by the scan: the
// lookup re-fetches by key instead of by position.
constexpr bool IsExternalPK(PkSpec spec) noexcept {
  switch (spec) {
    case PkSpec::ExternalRowId:
    case PkSpec::ExternalColumnKey:
      return true;
    case PkSpec::FileRowNumber:
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileOffset:
    case PkSpec::FileIndexPlusOffset:
      return false;
  }
}

// The file-shaped pk specs: row identity comes from (file, row-ish) -- the
// shapes whose builds capture a file manifest. NOTE: the stored pk COLUMN
// is the two-component struct below only for the glob variants;
// single-file sources store a scalar row pk.
constexpr bool IsFilePkSpec(PkSpec spec) noexcept {
  return !IsExternalPK(spec);
}

inline const duckdb::LogicalType& FileIndexRowNumberStructType() {
  static const auto kType = [] {
    duckdb::child_list_t<duckdb::LogicalType> fields;
    fields.emplace_back("file_index", duckdb::LogicalType::UBIGINT);
    fields.emplace_back("row_number", duckdb::LogicalType::BIGINT);
    return duckdb::LogicalType::STRUCT(std::move(fields));
  }();
  return kType;
}

struct ViewFastPath {
  const catalog::ViewDefinition* view = nullptr;
  std::vector<duckdb::Value> args;
  duckdb::named_parameter_map_t named_params;
  catalog::Oid server = 0;
  bool samples_files = false;
  bool is_glob = false;
  PkSpec pk_spec = PkSpec::FileRowNumber;
  bool supports_filters = false;
  bool supports_delta = false;
  catalog::RemotePath path;
  std::shared_ptr<const catalog::RemoteObject> remote;
  duckdb::LogicalType remote_key;
  bool key_changed = false;
  std::string function_name;
  // ExternalColumnKey: the key columns in order (any types, count >= 1).
  std::vector<ExternalKeyColumn> key_columns;

  bool ReadsIceberg() const { return function_name == "iceberg_scan"; }
  bool FilesCanGrow() const {
    return function_name != "read_parquet" && function_name != "read_arrow";
  }

  // The stored pk column's type -- what the create sink stages and
  // generated_pk declares/projects: one case per pk spec. A new spec must
  // decide its exposure here.
  duckdb::LogicalType GeneratedPkType() const;
};

std::optional<ViewFastPath> ResolveViewFastPath(
  duckdb::ClientContext& context, const catalog::ViewDefinition& view,
  const catalog::Options& index_options,
  const duckdb::LogicalType& stored_key = {});

void RequireStoredKey(const ViewFastPath& fp, std::string_view index);

std::vector<duckdb::idx_t> SourceColumnsOf(
  const ViewFastPath& view, std::span<const std::string_view> of_source);

std::vector<const duckdb::SeenColumn*> ColumnsSeenBy(const ViewFastPath& view);

std::vector<duckdb::column_t> BackfillPkVirtualColumns(const ViewFastPath& fp);

std::unique_ptr<duckdb::LogicalGet> BindFastPathSource(
  duckdb::ClientContext& context, const ViewFastPath& fp,
  std::shared_ptr<duckdb::MultiFileList> files = nullptr);

struct IcebergFilesInfo;

std::unique_ptr<duckdb::LogicalGet> BindIcebergFiles(
  duckdb::ClientContext& context, ViewFastPath fp,
  std::shared_ptr<duckdb::MultiFileList> files,
  std::shared_ptr<IcebergFilesInfo> info);

duckdb::MultiFileOptions FileOptionsOf(duckdb::ClientContext& context,
                                       const ViewFastPath& fp);

std::string FormatLookupLabel(const ViewFastPath& fp);

std::string FormatSourceRowId(const ViewFastPath& fp);

}  // namespace sdb::connector
