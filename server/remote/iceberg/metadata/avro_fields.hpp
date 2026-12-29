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
#include <map>
#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"

namespace duckdb {

enum class IcebergMissingField : uint8_t {
  Fails,
  IsNull,
  IsZero,
};

struct IcebergAvroField {
  int32_t id;
  Identifier name;
  LogicalType type;
  bool nullable;
  IcebergMissingField missing;
  std::vector<IcebergAvroField> children;
};

struct ManifestColumn {
  enum : idx_t {
    Status,
    SnapshotId,
    SequenceNumber,
    FileSequenceNumber,
    DataFile,
  };
};

struct DataFileField {
  enum : idx_t {
    FilePath,
    FileFormat,
    Partition,
    RecordCount,
    FileSizeInBytes,
    ColumnSizes,
    ValueCounts,
    NullValueCounts,
    NanValueCounts,
    LowerBounds,
    UpperBounds,
    SplitOffsets,
    EqualityIds,
    SortOrderId,
    Content,
    ReferencedDataFile,
    FirstRowId,
    ContentOffset,
    ContentSizeInBytes,
  };
};

struct ManifestListColumn {
  enum : idx_t {
    ManifestPath,
    ManifestLength,
    PartitionSpecId,
    AddedSnapshotId,
    AddedFilesCount,
    ExistingFilesCount,
    DeletedFilesCount,
    AddedRowsCount,
    ExistingRowsCount,
    DeletedRowsCount,
    Partitions,
    Content,
    SequenceNumber,
    MinSequenceNumber,
    FirstRowId,
  };
};

IcebergAvroField PartitionFieldToRead(
  const std::map<idx_t, LogicalType>& types_by_id);
IcebergAvroField PartitionFieldToWrite(
  std::span<const IcebergTypedPartitionField> fields);

std::vector<IcebergAvroField> ManifestFields(int32_t format_version,
                                             IcebergAvroField partition);
std::vector<IcebergAvroField> ManifestListFields(int32_t format_version);

}  // namespace duckdb
