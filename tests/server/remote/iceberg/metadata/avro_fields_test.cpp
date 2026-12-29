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

#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "server/remote/iceberg/metadata/avro_fields.hpp"

namespace {

using duckdb::DataFileField;
using duckdb::IcebergAvroField;
using duckdb::LogicalType;
using duckdb::ManifestColumn;
using duckdb::ManifestListColumn;

std::vector<std::string> NamesOf(const std::vector<IcebergAvroField>& fields) {
  std::vector<std::string> names;
  for (const auto& field : fields) {
    names.push_back(field.name.GetIdentifierName());
  }
  return names;
}

void CollectIds(const std::vector<IcebergAvroField>& fields,
                std::multiset<int32_t>& ids) {
  for (const auto& field : fields) {
    ids.insert(field.id);
    CollectIds(field.children, ids);
  }
}

void ExpectPrefix(const std::vector<std::string>& shorter,
                  const std::vector<std::string>& longer) {
  ASSERT_LE(shorter.size(), longer.size());
  EXPECT_EQ(shorter, std::vector(longer.begin(),
                                 longer.begin() +
                                   static_cast<ptrdiff_t>(shorter.size())));
}

std::vector<IcebergAvroField> Manifest(int32_t version) {
  return duckdb::ManifestFields(version, duckdb::PartitionFieldToRead({}));
}

TEST(IcebergAvroFieldsTest, PositionsNameTheirFields) {
  const auto manifest = Manifest(duckdb::kIcebergV3);
  EXPECT_EQ(manifest[ManifestColumn::Status].name, "status");
  EXPECT_EQ(manifest[ManifestColumn::SnapshotId].name, "snapshot_id");
  EXPECT_EQ(manifest[ManifestColumn::SequenceNumber].name, "sequence_number");
  EXPECT_EQ(manifest[ManifestColumn::FileSequenceNumber].name,
            "file_sequence_number");
  EXPECT_EQ(manifest[ManifestColumn::DataFile].name, "data_file");

  const std::pair<duckdb::idx_t, const char*> file_fields[] = {
    {DataFileField::FilePath, "file_path"},
    {DataFileField::FileFormat, "file_format"},
    {DataFileField::Partition, "partition"},
    {DataFileField::RecordCount, "record_count"},
    {DataFileField::FileSizeInBytes, "file_size_in_bytes"},
    {DataFileField::ColumnSizes, "column_sizes"},
    {DataFileField::ValueCounts, "value_counts"},
    {DataFileField::NullValueCounts, "null_value_counts"},
    {DataFileField::NanValueCounts, "nan_value_counts"},
    {DataFileField::LowerBounds, "lower_bounds"},
    {DataFileField::UpperBounds, "upper_bounds"},
    {DataFileField::SplitOffsets, "split_offsets"},
    {DataFileField::EqualityIds, "equality_ids"},
    {DataFileField::SortOrderId, "sort_order_id"},
    {DataFileField::Content, "content"},
    {DataFileField::ReferencedDataFile, "referenced_data_file"},
    {DataFileField::FirstRowId, "first_row_id"},
    {DataFileField::ContentOffset, "content_offset"},
    {DataFileField::ContentSizeInBytes, "content_size_in_bytes"},
  };
  const auto& file = manifest[ManifestColumn::DataFile].children;
  ASSERT_EQ(file.size(), std::size(file_fields));
  for (const auto& [position, name] : file_fields) {
    EXPECT_EQ(file[position].name, name);
  }

  const std::pair<duckdb::idx_t, const char*> list_fields[] = {
    {ManifestListColumn::ManifestPath, "manifest_path"},
    {ManifestListColumn::ManifestLength, "manifest_length"},
    {ManifestListColumn::PartitionSpecId, "partition_spec_id"},
    {ManifestListColumn::AddedSnapshotId, "added_snapshot_id"},
    {ManifestListColumn::AddedFilesCount, "added_files_count"},
    {ManifestListColumn::ExistingFilesCount, "existing_files_count"},
    {ManifestListColumn::DeletedFilesCount, "deleted_files_count"},
    {ManifestListColumn::AddedRowsCount, "added_rows_count"},
    {ManifestListColumn::ExistingRowsCount, "existing_rows_count"},
    {ManifestListColumn::DeletedRowsCount, "deleted_rows_count"},
    {ManifestListColumn::Partitions, "partitions"},
    {ManifestListColumn::Content, "content"},
    {ManifestListColumn::SequenceNumber, "sequence_number"},
    {ManifestListColumn::MinSequenceNumber, "min_sequence_number"},
    {ManifestListColumn::FirstRowId, "first_row_id"},
  };
  const auto list = duckdb::ManifestListFields(duckdb::kIcebergV3);
  ASSERT_EQ(list.size(), std::size(list_fields));
  for (const auto& [position, name] : list_fields) {
    EXPECT_EQ(list[position].name, name);
  }
}

TEST(IcebergAvroFieldsTest, OlderVersionsHaveTheFirstFieldsOfNewerOnes) {
  for (int32_t version = 1; version < duckdb::kIcebergV3; ++version) {
    ExpectPrefix(
      NamesOf(Manifest(version)[ManifestColumn::DataFile].children),
      NamesOf(Manifest(version + 1)[ManifestColumn::DataFile].children));
    ExpectPrefix(NamesOf(duckdb::ManifestListFields(version)),
                 NamesOf(duckdb::ManifestListFields(version + 1)));
  }
}

TEST(IcebergAvroFieldsTest, EveryIdIsUsedOnce) {
  for (const auto& fields : {Manifest(duckdb::kIcebergV3),
                             duckdb::ManifestListFields(duckdb::kIcebergV3)}) {
    std::multiset<int32_t> ids;
    CollectIds(fields, ids);
    EXPECT_EQ(ids.size(), std::set<int32_t>(ids.begin(), ids.end()).size());
  }
}

TEST(IcebergAvroFieldsTest, AVoidPartitionFieldKeepsTheTypeOfItsColumn) {
  duckdb::IcebergPartitionSpecField dropped;
  dropped.transform = duckdb::IcebergTransform("void");
  dropped.source_id = 1;
  dropped.partition_field_id = 1000;
  dropped.SetPartitionSpecFieldName("price");
  duckdb::IcebergPartitionSpecField bucket;
  bucket.transform = duckdb::IcebergTransform("bucket[16]");
  bucket.source_id = 2;
  bucket.partition_field_id = 1001;
  bucket.SetPartitionSpecFieldName("name");
  const std::vector<duckdb::IcebergTypedPartitionField> fields{
    {dropped, LogicalType::DECIMAL(10, 2)}, {bucket, LogicalType::VARCHAR}};

  const auto partition = duckdb::PartitionFieldToWrite(fields);
  ASSERT_EQ(partition.children.size(), 2);
  EXPECT_EQ(partition.children[0].id, 1000);
  EXPECT_EQ(partition.children[0].type, LogicalType::DECIMAL(10, 2));
  EXPECT_TRUE(partition.children[0].nullable);
  EXPECT_EQ(partition.children[1].id, 1001);
  EXPECT_EQ(partition.children[1].type, LogicalType{LogicalType::INTEGER});
}

}  // namespace
