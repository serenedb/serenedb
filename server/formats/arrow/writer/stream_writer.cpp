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

#include "server/formats/arrow/writer/stream_writer.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <limits>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "server/formats/arrow/ipc/file_format.hpp"
#include "server/formats/arrow/schema_util.hpp"

namespace duckdb::ext_arrow {
namespace {

constexpr char kTotalCompressedSize[] = "total_compressed_size";
constexpr char kTotalUncompressedSize[] = "total_uncompressed_size";
constexpr char kTypeKey[] = ":type";
constexpr char kTypeDetailsKey[] = ":type_details";
constexpr char kTypePrecisionKey[] = ":type_precision";
constexpr char kTypeScaleKey[] = ":type_scale";

//! Sets keys of an owned schema's metadata, replacing the values of keys it has
void SetSchemaMetadata(
  ArrowSchema* schema,
  std::span<const std::pair<std::string, std::string>> metadata) {
  auto pairs = ArrowMetadataRead(schema->metadata);
  for (const auto& item : metadata) {
    bool replaced = false;
    for (auto& pair : pairs) {
      if (pair.first == item.first) {
        pair.second = item.second;
        replaced = true;
      }
    }
    if (!replaced) {
      pairs.push_back(item);
    }
  }
  ArrowSchemaSetMetadata(*schema, ArrowMetadataEncode(pairs));
}

// The child types in the order Arrow lays out the children of the field
std::vector<LogicalType> GetTypeChildren(const LogicalType& type) {
  std::vector<LogicalType> children;
  switch (type.id()) {
    case LogicalTypeId::LIST:
      children.push_back(ListType::GetChildType(type));
      break;
    case LogicalTypeId::ARRAY:
      children.push_back(ArrayType::GetChildType(type));
      break;
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      irs::containers::ReserveMore(children,
                                   StructType::GetChildTypes(type).size());
      for (const auto& child : StructType::GetChildTypes(type)) {
        children.push_back(child.second);
      }
      break;
    case LogicalTypeId::MAP:
      children.push_back(MapType::KeyType(type));
      children.push_back(MapType::ValueType(type));
      break;
    case LogicalTypeId::UNION:
      irs::containers::ReserveMore(children, UnionType::GetMemberCount(type));
      for (idx_t member_index = 0;
           member_index < UnionType::GetMemberCount(type); member_index++) {
        children.push_back(UnionType::GetMemberType(type, member_index));
      }
      break;
    default:
      break;
  }
  return children;
}

// Adds <namespace>:type and <namespace>:type_details to the field, and recurses
// so every nested list, array, struct, map and union child is described as well
void AddTypeMetadata(ArrowSchema* schema, const LogicalType& type,
                     const std::string& type_metadata_namespace) {
  std::vector<std::pair<std::string, std::string>> metadata;
  if (type.IsNamed()) {
    metadata.emplace_back(absl::StrCat(type_metadata_namespace, kTypeKey),
                          type.Name());
  } else {
    metadata.emplace_back(absl::StrCat(type_metadata_namespace, kTypeKey),
                          magic_enum::enum_name(type.id()));
  }
  metadata.emplace_back(absl::StrCat(type_metadata_namespace, kTypeDetailsKey),
                        type.ToString());
  if (type.id() == LogicalTypeId::DECIMAL) {
    uint8_t width, scale;
    type.GetDecimalProperties(width, scale);
    metadata.emplace_back(
      absl::StrCat(type_metadata_namespace, kTypePrecisionKey),
      absl::StrCat(width));
    metadata.emplace_back(absl::StrCat(type_metadata_namespace, kTypeScaleKey),
                          absl::StrCat(scale));
  }
  SetSchemaMetadata(schema, metadata);
  if (type.id() == LogicalTypeId::VARIANT) {
    return;
  }
  // Arrow keeps map keys and values under an entries struct, which has no
  // DuckDB type
  ArrowSchema* parent = schema;
  if (type.id() == LogicalTypeId::MAP) {
    if (schema->n_children != 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Arrow map for ", type.ToString(), " has no entries struct"));
    }
    parent = schema->children[0];
  }
  const auto children = GetTypeChildren(type);
  if (static_cast<idx_t>(parent->n_children) != children.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Arrow children do not match the children of ", type.ToString()));
  }
  for (idx_t child_index = 0; child_index < children.size(); child_index++) {
    AddTypeMetadata(parent->children[child_index], children[child_index],
                    type_metadata_namespace);
  }
}

}  // namespace

ArrowStreamWriter::ArrowStreamWriter(
  const ClientProperties& options_p, FileSystem& fs,
  const std::string& file_path, const std::vector<LogicalType>& logical_types,
  const ArrowSchema& schema_p,
  std::span<const std::pair<std::string, std::string>> metadata,
  std::span<const ArrowFieldMetadata> field_metadata,
  const ArrowIpcCompressionOptions& compression, bool file_format,
  bool size_metadata)
  : options(options_p),
    allocator(BufferAllocator::Get(*options.client_context)),
    compression(compression),
    logical_types(logical_types),
    file_format(file_format),
    size_metadata(size_metadata) {
  InitSchema(schema_p, metadata, field_metadata);
  InitOutputFile(fs, file_path);
}

void ArrowStreamWriter::InitSchema(
  const ArrowSchema& schema_p,
  std::span<const std::pair<std::string, std::string>> metadata,
  std::span<const ArrowFieldMetadata> field_metadata) {
  // Copy into an owned schema so the metadata set below is freed with it
  ArrowSchemaCopy(*(&schema_p), *(schema.get()));
  if (!metadata.empty()) {
    SetSchemaMetadata(schema.get(), metadata);
  }
  for (const auto& field : field_metadata) {
    SetSchemaMetadata(schema->children[field.column_index], field.metadata);
  }
  if (size_metadata) {
    // Reserve space for the longest totals before writing any record batches
    const auto max_size = absl::StrCat(std::numeric_limits<int64_t>::max());
    SetSchemaMetadata(schema.get(), {{kTotalCompressedSize, max_size},
                                     {kTotalUncompressedSize, max_size}});
  }
  ArrowBatchStatsInit(
    &batch_stats,
    NumericCast<int64_t>(
      ArrowIpcEncoder(*schema.get()).Tree().Root().subtree_buffers),
    file_format);
}

void ArrowStreamWriter::InitOutputFile(FileSystem& fs,
                                       const std::string& file_path) {
  file = std::make_unique<CopyFileWriter>(
    *options.client_context, fs, file_path, FileCompressionType::UNCOMPRESSED,
    std::string(), std::nullopt, true);
  if (size_metadata && !file->OverwritesInPlace()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "SIZE_METADATA requires a seekable local output to update the schema"));
  }
  if (file_format) {
    file->WriteFrame(const_data_ptr_cast(kArrowIPCFileMagic),
                     kArrowIPCFileHeaderSize);
  }
}

void ArrowStreamWriter::WriteSchema() {
  auto serializer = NewSerializer();
  serializer->SerializeSchema(schema.get());
  schema_message_size = serializer->Flush(*file).metadata_length;
}

std::unique_ptr<ColumnDataCollectionSerializer>
ArrowStreamWriter::NewSerializer() const {
  auto serializer = std::make_unique<ColumnDataCollectionSerializer>(
    options, allocator, compression,
    size_metadata || file->WrittenStatistics());
  serializer->Init(schema.get(), logical_types);
  return serializer;
}

void ArrowStreamWriter::Flush(ColumnDataCollectionSerializer& serializer) {
  absl::MutexLock guard(lock);
  auto block = serializer.Flush(*file);
  if (file_format) {
    blocks.push_back(block);
  }
  if (size_metadata || file->WrittenStatistics()) {
    ArrowBatchStatsAdd(&batch_stats, &serializer.BatchMeasure(),
                       block.metadata_length, block.body_length,
                       compression.type != ArrowIpcCodec::NONE);
    file->AddRows(NumericCast<idx_t>(serializer.BatchMeasure().length));
  }
}

void ArrowStreamWriter::Finalize() {
  const auto end_of_stream = ArrowIpcEncoder::EndOfStream();
  absl::MutexLock guard(lock);
  file->WriteFrame(const_data_ptr_cast(end_of_stream.data()),
                   end_of_stream.size());
  if (file_format) {
    WriteFooter();
  }
  file->Close();
  if (auto written_stats = file->WrittenStatistics()) {
    // Reported by name, like row_group_count for parquet
    written_stats->footer_size_bytes = footer_size_bytes;
    auto& extra_info = written_stats->extra_info;
    extra_info["record_batch_count"] =
      Value::UBIGINT(batch_stats.record_batch_count);
    extra_info["total_compressed_size"] =
      Value::UBIGINT(batch_stats.total_compressed_size);
    extra_info["total_uncompressed_size"] =
      Value::UBIGINT(batch_stats.total_uncompressed_size);
    extra_info["peak_read_memory_bytes"] =
      Value::UBIGINT(ArrowBatchStatsPeakReadMemoryBytes(&batch_stats));
    // Final even with SIZE_METADATA, which rewrites the schema at its reserved
    // size
    extra_info["schema_size_bytes"] = Value::UBIGINT(schema_message_size);
  }
}

void ArrowStreamWriter::WriteFooter() {
  auto serializer = NewSerializer();
  ArrowSchemaWrapper footer_schema;
  ArrowSchemaCopy(*(schema.get()), *(footer_schema.get()));
  if (size_metadata) {
    SetSchemaMetadata(
      footer_schema.get(),
      {{kTotalCompressedSize, absl::StrCat(batch_stats.total_compressed_size)},
       {kTotalUncompressedSize,
        absl::StrCat(batch_stats.total_uncompressed_size)}});
    // Update the opening schema to match the footer without changing its
    // reserved size
    serializer->SerializeSchema(footer_schema.get(), schema_message_size);
    auto opening_schema = serializer->GetHeader();
    file->Overwrite(opening_schema.data.get(), opening_schema.size,
                    kArrowIPCFileHeaderSize);
  }
  serializer->SerializeFooter(std::move(footer_schema), blocks);
  auto footer = serializer->GetHeader();
  footer_size_bytes = Value::UBIGINT(NumericCast<uint64_t>(footer.size));
  const auto footer_size =
    absl::little_endian::FromHost(NumericCast<int32_t>(footer.size));
  auto batch = file->StartBatch();
  batch.WriteData(footer.data.get(), footer.size);
  batch.WriteData(const_data_ptr_cast(&footer_size), sizeof(footer_size));
  batch.WriteData(const_data_ptr_cast(kArrowIPCFileMagic),
                  kArrowIPCFileMagicSize);
  batch.Finish();
}

void ArrowStreamWriter::SetTypeMetadata(
  ArrowSchema& schema, std::span<const LogicalType> types,
  const std::string& type_metadata_namespace) {
  if (static_cast<idx_t>(schema.n_children) != types.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Arrow schema does not match the written columns"));
  }
  for (idx_t column_index = 0; column_index < types.size(); column_index++) {
    AddTypeMetadata(schema.children[column_index], types[column_index],
                    type_metadata_namespace);
  }
}

bool ArrowStreamWriter::IsTypeMetadataKey(
  const std::string& key, const std::string& type_metadata_namespace) {
  for (const auto suffix :
       {kTypeKey, kTypeDetailsKey, kTypePrecisionKey, kTypeScaleKey}) {
    if (key == type_metadata_namespace + suffix) {
      return true;
    }
  }
  return false;
}
bool ArrowStreamWriter::IsSizeMetadataKey(const std::string& key) {
  return key == kTotalCompressedSize || key == kTotalUncompressedSize;
}

}  // namespace duckdb::ext_arrow
