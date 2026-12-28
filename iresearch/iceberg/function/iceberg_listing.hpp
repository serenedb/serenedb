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

#include <cstddef>
#include <memory>
#include <span>
#include <string_view>

#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/planning/snapshot/iceberg_scan_info.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

template<>
struct ListedCell<Vector> {
  static void Write(Vector& vector, idx_t row, const Vector& value) {
    VectorOperations::Copy(value, vector, 1, 0, row);
  }
};

inline constexpr auto kListedUnsigned = [] {
  return LogicalType{LogicalTypeId::UBIGINT};
};

struct ListedScan final : TableFunctionData {
  std::span<const IcebergManifestListEntry> Manifests() const noexcept {
    return manifests ? std::span{manifests->GetManifestFilesConst()}
                     : std::span<const IcebergManifestListEntry>{};
  }

  std::shared_ptr<const IcebergScanInfo> scan;
  std::unique_ptr<IcebergManifestList> manifests;
};

struct ListedFile {
  const IcebergManifestFile* manifest = nullptr;
  const IcebergManifestEntry* entry = nullptr;
};

class ListedFiles {
 public:
  explicit ListedFiles(const ListedScan& scan) noexcept
    : _manifests{scan.Manifests()} {}

  const ListedFile* Next(ClientContext& context);
  double Progress() const noexcept {
    return _manifests.empty() ? 100.0
                              : 100.0 * static_cast<double>(_manifest) /
                                  static_cast<double>(_manifests.size());
  }

 private:
  std::span<const IcebergManifestListEntry> _manifests;
  size_t _manifest = 0;
  size_t _entry = 0;
  ListedFile _row;
};

FunctionSignature ListedTableSignature(bool snapshots);
std::unique_ptr<FunctionData> BindListedTable(ClientContext& context,
                                              TableFunctionBindInput& input);
std::unique_ptr<FunctionData> BindListedFiles(ClientContext& context,
                                              TableFunctionBindInput& input);

Vector JsonToVariant(ClientContext& context, std::string_view json);

}  // namespace duckdb
