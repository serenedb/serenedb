////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>

#include <functional>
#include <span>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/remote/iceberg/metadata/record_columns.hpp"

namespace duckdb {
namespace manifest_file {

ManifestReader::ManifestReader(const AvroScan& scan)
  : BaseManifestReader(scan) {}

ManifestReader::~ManifestReader() = default;

void ManifestReader::Read() {
  if (finished) {
    return;
  }
  ScanInternal();
}

namespace {

void ReadPartitions(
  const char* name, const Vector& partition,
  const std::map<idx_t, LogicalType>& partition_field_id_to_type,
  const IcebergPartitionSpec& partition_spec,
  std::span<IcebergManifestEntry> entries) {
  if (partition.GetType().id() == LogicalTypeId::SQLNULL) {
    return;
  }
  const auto present = partition.Validity();
  auto& children = StructVector::GetEntries(partition);
  D_ASSERT(children.size() == partition_field_id_to_type.size());
  auto child = children.begin();
  for (const auto& [field_id, type] : partition_field_id_to_type) {
    const auto& values = *child++;
    if (absl::c_none_of(partition_spec.fields, [&](const auto& field) {
          return field.partition_field_id == field_id;
        })) {
      continue;
    }
    for (idx_t row = 0; row < entries.size(); ++row) {
      if (!present.IsValid(row)) {
        sdb::remote::ThrowNull(name);
      }
      entries[row].data_file.partition_info.emplace_back(field_id,
                                                         values.GetValue(row));
    }
  }
}

}  // namespace

void ManifestReader::ReadChunk(
  DataChunk& chunk,
  const std::map<idx_t, LogicalType>& partition_field_id_to_type,
  IcebergManifestReaderInput& input,
  std::vector<IcebergManifestEntry>& result) {
  const auto manifest_format_version = input.metadata.format_version;
  const auto table_format_version = input.table_format_version;
  if (manifest_format_version > table_format_version) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Manifest file has format-version ", manifest_format_version,
              ", which is newer than the table's format-version ",
              table_format_version));
  }

  const auto start = result.size();
  result.resize(start + chunk.size());
  const auto entries = std::span{result}.subspan(start);
  sdb::remote::ForEachColumn<IcebergManifestEntry>(
    table_format_version, [&](const auto& column, size_t i) {
      sdb::remote::ReadColumn(column, chunk.data[i], entries, std::identity{});
    });
  const auto& file = StructVector::GetEntries(chunk.data.back());
  sdb::remote::ForEachColumn<IcebergDataFile>(
    table_format_version,
    absl::Overload{
      [&](const IcebergDataFile::PartitionColumn& column, size_t i) {
        ReadPartitions(column.name, file[i], partition_field_id_to_type,
                       input.partition_spec, entries);
      },
      [&](const auto& column, size_t i) {
        if (column.rules.since <= manifest_format_version) {
          sdb::remote::ReadColumn(column, file[i], entries,
                                  &IcebergManifestEntry::data_file);
        }
      },
    });
  if (manifest_format_version < 2) {
    //! SPEC: Manifest entry fields sequence_number and file_sequence_number
    //! must default to 0
    for (auto& entry : entries) {
      entry.SetSequenceNumber(0);
      entry.SetFileSequenceNumber(0);
    }
  }
}

}  // namespace manifest_file
}  // namespace duckdb
