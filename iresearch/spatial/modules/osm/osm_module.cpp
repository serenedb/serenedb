////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/spatial/modules/osm/osm_module.hpp"

#include <absl/base/internal/endian.h>

#include <iresearch/spatial/util/function_builder.hpp>

#include "iresearch/common/file_system.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/formats/block_codecs.hpp"
#include "iresearch/formats/protobuf.hpp"
#include "iresearch/formats/row_input.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

//------------------------------------------------------------------------------
// OSM Table Function
//------------------------------------------------------------------------------

struct BindData final : TableFunctionData {
  OpenFileInfo file_name;

  explicit BindData(OpenFileInfo file_name) : file_name(std::move(file_name)) {}
};

std::unique_ptr<FunctionData> Bind(ClientContext& context,
                                   TableFunctionBindInput& input,
                                   std::vector<LogicalType>& return_types,
                                   std::vector<Identifier>& names) {
  // Create an enum type for all osm kinds
  std::vector<string_t> enum_values = {"node", "way", "relation", "changeset"};
  auto varchar_vector = Vector(LogicalType::VARCHAR, enum_values.size());
  auto varchar_data = FlatVector::GetDataMutable<string_t>(varchar_vector);
  for (idx_t i = 0; i < enum_values.size(); i++) {
    auto str = enum_values[i];
    varchar_data[i] =
      str.IsInlined() ? str : StringVector::CopyString(varchar_vector, str);
  }

  // Set return types
  return_types.push_back(LogicalType::ENUM(varchar_vector, enum_values.size()));
  names.push_back("kind");

  return_types.push_back(LogicalType::BIGINT);
  names.push_back("id");

  return_types.push_back(
    LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
  names.push_back("tags");

  return_types.push_back(LogicalType::LIST(LogicalType::BIGINT));
  names.push_back("refs");

  return_types.push_back(LogicalType::DOUBLE);
  names.push_back("lat");

  return_types.push_back(LogicalType::DOUBLE);
  names.push_back("lon");

  return_types.push_back(LogicalType::LIST(LogicalType::VARCHAR));
  names.push_back("ref_roles");

  // Create an enum type for the member kind
  std::vector<string_t> member_enum_values = {"node", "way", "relation"};
  auto member_varchar_vector =
    Vector(LogicalType::VARCHAR, member_enum_values.size());
  auto member_varchar_data =
    FlatVector::GetDataMutable<string_t>(member_varchar_vector);
  for (idx_t i = 0; i < member_enum_values.size(); i++) {
    auto str = member_enum_values[i];
    member_varchar_data[i] =
      str.IsInlined() ? str
                      : StringVector::CopyString(member_varchar_vector, str);
  }

  return_types.push_back(LogicalType::LIST(
    LogicalType::ENUM(member_varchar_vector, member_enum_values.size())));
  names.push_back("ref_types");

  // Create bind data
  return std::make_unique<BindData>(
    TableFunctionFileBindInput::GetFile(context, input));
}

enum class FileBlockType {
  Header,
  Data,
};

struct OsmBlob {
  FileBlockType type;
  AllocatedData data;
  idx_t size;
  idx_t blob_idx;

  explicit OsmBlob(FileBlockType type, AllocatedData data, idx_t size,
                   idx_t blob_idx)
    : type(type), data(std::move(data)), size(size), blob_idx(blob_idx) {}
};

struct FileBlock {
  FileBlockType type;  // type of block
  AllocatedData data;  // raw or decompressed data
  idx_t size;          // size of the data
  idx_t block_idx;     // index of the block in the file

  explicit FileBlock(FileBlockType type, AllocatedData data, idx_t size,
                     idx_t block_idx)
    : type(type), data(std::move(data)), size(size), block_idx(block_idx) {}
};

std::unique_ptr<FileBlock> DecompressBlob(ClientContext& context, OsmBlob& blob,
                                          BlockDecompressor& decompressor) {
  auto& buffer_manager = BufferManager::GetBufferManager(context);
  ProtobufReader reader(reinterpret_cast<const char*>(blob.data.get()),
                        blob.size);

  // TODO: For now we assume they are all zlib compressed
  reader.Next(2);
  auto blob_uncompressed_size = reader.ReadInt32();
  if (blob_uncompressed_size < 0 ||
      blob_uncompressed_size >= 32 * 1024 * 1024) {
    throw ParserException("Invalid uncompressed size %d in Blob",
                          blob_uncompressed_size);
  }
  reader.Next(3);
  auto view = reader.ReadView();

  auto uncompressed_handle =
    buffer_manager.GetBufferAllocator().Allocate(blob_uncompressed_size);
  std::string error;
  if (!decompressor.TryDecompress(
        BlockCodec::ZLIB, const_data_ptr_cast(view.data()), view.size(),
        uncompressed_handle.get(), blob_uncompressed_size, error)) {
    throw ParserException("Failed to inflate zlib: %s", error);
  }

  return std::make_unique<FileBlock>(blob.type, std::move(uncompressed_handle),
                                     blob_uncompressed_size, blob.blob_idx);
};

class GlobalState final : public GlobalTableFunctionState {
  absl::Mutex lock;
  std::unique_ptr<FileHandle> handle;
  idx_t file_size;
  bool done;
  idx_t blob_index;
  std::atomic<idx_t> bytes_read;
  idx_t max_threads;

  bool ReadPart(data_ptr_t target, idx_t size, const char* part,
                bool allow_eof = false) {
    const auto count = ReadUpTo(*handle, target, size);
    if (count != size) {
      if (allow_eof && !count) {
        return false;
      }
      throw ParserException("Unexpected end of file when reading %s", part);
    }
    bytes_read += size;
    return true;
  }

 public:
  GlobalState(std::unique_ptr<FileHandle> handle, idx_t file_size,
              idx_t max_threads)
    : handle(std::move(handle)),
      file_size(file_size),
      done(false),
      blob_index(0),
      bytes_read(0),
      max_threads(max_threads) {}

  double GetProgress() const {
    return file_size ? 100.0 * bytes_read.load() / file_size : -1.0;
  }

  idx_t MaxThreads() const override { return max_threads; }

  std::unique_ptr<OsmBlob> GetNextBlob(ClientContext& context) {
    absl::MutexLock glock(lock);

    if (done) {
      return nullptr;
    }

    auto& buffer_manager = BufferManager::GetBufferManager(context);

    // The format is a repeating sequence of:
    //    int4: length of the BlobHeader message in network byte order
    //    serialized BlobHeader message
    //    serialized Blob message (size is given in the header)

    // Read the length of the BlobHeader
    data_t header_length_be[4];
    if (!ReadPart(header_length_be, sizeof(header_length_be),
                  "BlobHeader length", true)) {
      done = true;
      return nullptr;
    }
    const auto header_length =
      static_cast<int32_t>(absl::big_endian::Load32(header_length_be));
    if (header_length <= 0 || header_length >= 64 * 1024) {
      throw ParserException("Invalid OSM BlobHeader length");
    }

    // Read the BlobHeader
    auto header_buffer =
      buffer_manager.GetBufferAllocator().Allocate(header_length);
    ReadPart(header_buffer.get(), header_length, "BlobHeader");

    ProtobufReader reader(char_ptr_cast(header_buffer.get()), header_length);

    // 1 - type of the blob
    reader.Next(1);
    auto type_str = reader.ReadString();
    FileBlockType type;
    if (type_str == "OSMHeader") {
      type = FileBlockType::Header;
    } else if (type_str == "OSMData") {
      type = FileBlockType::Data;
    } else {
      throw ParserException("Unexpected fileblock type in Blob");
    }
    // 3 - size of the next blob
    reader.Next(3);
    auto blob_length = reader.ReadInt32();  // size of the next blob

    // Sanity check
    constexpr int32_t max_serialized_blob = 64 * 1024 * 1024;
    if (blob_length <= 0 || blob_length > max_serialized_blob) {
      throw ParserException("Invalid OSM Blob length");
    }

    // Read the Blob
    const auto size = NumericCast<idx_t>(blob_length);
    if (file_size && size > file_size - bytes_read.load()) {
      throw ParserException("Unexpected end of file when reading Blob");
    }
    auto blob_buffer = buffer_manager.GetBufferAllocator().Allocate(size);
    ReadPart(blob_buffer.get(), size, "Blob");

    return std::make_unique<OsmBlob>(type, std::move(blob_buffer), blob_length,
                                     blob_index++);
  }
};

std::unique_ptr<GlobalTableFunctionState> InitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& bind_data = downCast<BindData>(*input.bind_data);

  auto& fs = FileSystem::GetFileSystem(context);
  const auto& file_name = bind_data.file_name;

  auto handle = fs.OpenFile(file_name, FileFlags::FILE_FLAGS_READ |
                                         FileLockType::READ_LOCK |
                                         FileCompressionType::AUTO_DETECT);
  auto file_size = handle->CanSeek() ? handle->GetFileSize() : 0;

  auto max_threads = TaskScheduler::QueryThreads(context);

  auto global_state =
    std::make_unique<GlobalState>(std::move(handle), file_size, max_threads);

  // Read the first blob to get the header
  auto blob = global_state->GetNextBlob(context);
  if (!blob || blob->type != FileBlockType::Header) {
    throw ParserException("First blob in file is not a header");
  }

  return std::move(global_state);
}

struct LocalState final : LocalTableFunctionState {
  BlockDecompressor decompressor;
  std::unique_ptr<FileBlock> block;
  std::vector<std::string> string_table;
  int32_t granularity;
  int64_t lat_offset;
  int64_t lon_offset;

  void SetBlock(std::unique_ptr<FileBlock> block) {
    this->block = std::move(block);
    Reset();
  }

  void Reset() {
    string_table.clear();
    granularity = 100;
    lat_offset = 0;
    lon_offset = 0;

    block_reader =
      ProtobufReader(const_char_ptr_cast(block->data.get()), block->size);
    block_reader.Next(1);  // String table
    auto string_table_reader = block_reader.ReadMessage();
    while (string_table_reader.Next(1)) {
      string_table.push_back(string_table_reader.ReadString());
    }

    // Need to read ahead without advancing block_reader
    auto reader_copy = block_reader;

    // Read the granularity and optional offsets
    if (reader_copy.Next(17)) {
      granularity = reader_copy.ReadInt32();
    }
    if (reader_copy.Next(19)) {
      lat_offset = reader_copy.ReadInt64();
    }
    if (reader_copy.Next(20)) {
      lon_offset = reader_copy.ReadInt64();
    }

    state = ParseState::Block;
  }

  ProtobufReader block_reader;
  ProtobufReader group_reader;

  idx_t dense_node_index;
  std::vector<int64_t> dense_node_ids;
  std::vector<uint32_t> dense_node_tags;
  std::vector<list_entry_t> dense_node_tag_entries;
  std::vector<int64_t> dense_node_lats;
  std::vector<int64_t> dense_node_lons;

  enum class ParseState {
    Block,
    Group,
    DenseNodes,
    End,
  };

  ParseState state = ParseState::Block;

  // Returns false if there is data left to read but we've reached the capacity
  // Returns true if block is empty and we are done
  bool TryRead(DataChunk& output, idx_t& index, idx_t capacity) {
    // Main finite state machine
    while (index < capacity) {
      switch (state) {
        case ParseState::Block:
          if (block_reader.Next(2)) {
            group_reader = block_reader.ReadMessage();
            state = ParseState::Group;
          } else {
            state = ParseState::End;
          }
          break;
        case ParseState::Group:
          if (group_reader.Next()) {
            switch (group_reader.Tag()) {
                // Nodes
              case 1: {
                ScanNode(output, index, capacity);
              } break;
                // Dense nodes
              case 2: {
                PrepareDenseNodes(output, index, capacity);
                state = ParseState::DenseNodes;
              } break;
                // Way
              case 3: {
                ScanWay(output, index, capacity);
              } break;
                // Relation
              case 4: {
                ScanRelation(output, index, capacity);
              } break;
                // Changeset
              case 5: {
                // Skip for now.
                group_reader.Skip();
              } break;
              default: {
                group_reader.Skip();
              } break;
            }
          } else {
            state = ParseState::Block;
          }
          break;
        case ParseState::DenseNodes: {
          auto done = ScanDenseNodes(output, index, capacity);
          if (done) {
            state = ParseState::Group;
          }
        } break;
        case ParseState::End:
        default:
          return true;
      }
    }
    return false;
  }

  void ScanNode(DataChunk& output, idx_t& index, idx_t capacity) {
    auto node = group_reader.ReadMessage();

    ProtobufReader::PackedUint32 key_iter;
    ProtobufReader::PackedUint32 val_iter;

    while (node.Next()) {
      switch (node.Tag()) {
        case 1: {  // ID
          auto id = node.ReadSint64();
          FlatVector::GetDataMutable<uint8_t>(output.data[0])[index] = 0;
          FlatVector::GetDataMutable<int64_t>(output.data[1])[index] = id;
        } break;
        case 2: {  // Tag Keys
          key_iter = node.ReadPackedUint32();
        } break;
        case 3: {  // Tag Vals
          val_iter = node.ReadPackedUint32();
        } break;
        case 8: {  // Lat
          auto lat = node.ReadSint64();
          FlatVector::GetDataMutable<double>(output.data[4])[index] =
            0.000000001 * (lat_offset + (granularity * lat));
        } break;
        case 9: {  // Lon
          auto lon = node.ReadSint64();
          FlatVector::GetDataMutable<double>(output.data[5])[index] =
            0.000000001 * (lon_offset + (granularity * lon));
        } break;
        default:
          node.Skip();
      }
    }

    // Read tags
    if (!key_iter.empty() && !val_iter.empty()) {
      auto tag_count = key_iter.size();
      auto total_tags = ListVector::GetListSize(output.data[2]);
      ListVector::Reserve(output.data[2], total_tags + tag_count);
      ListVector::SetListSize(output.data[2], total_tags + tag_count);
      auto& tag_entry =
        FlatVector::GetDataMutable<list_entry_t>(output.data[2])[index];

      tag_entry.offset = total_tags;
      tag_entry.length = tag_count;

      auto& key_vector = MapVector::GetKeys(output.data[2]);
      auto& value_vector = MapVector::GetValues(output.data[2]);

      auto keys = key_iter.begin();
      auto vals = val_iter.begin();
      for (idx_t i = tag_entry.offset; i < tag_entry.offset + tag_count; i++) {
        FlatVector::GetDataMutable<string_t>(key_vector)[i] =
          StringVector::AddString(key_vector, string_table[*keys++]);
        FlatVector::GetDataMutable<string_t>(value_vector)[i] =
          StringVector::AddString(value_vector, string_table[*vals++]);
      }
    } else {
      FlatVector::SetNull(output.data[2], index, true);
    }

    // Node has no refs, ref_roles or ref_types
    FlatVector::SetNull(output.data[3], index, true);
    FlatVector::SetNull(output.data[6], index, true);
    FlatVector::SetNull(output.data[7], index, true);

    index++;
  }

  void PrepareDenseNodes(DataChunk& output, idx_t& index, idx_t capacity) {
    dense_node_index = 0;
    dense_node_ids.clear();
    dense_node_tags.clear();
    dense_node_tag_entries.clear();
    dense_node_lats.clear();
    dense_node_lons.clear();

    auto dense_nodes = group_reader.ReadMessage();

    while (dense_nodes.Next()) {
      switch (dense_nodes.Tag()) {
        case 1: {  // ID
          auto ids = dense_nodes.ReadPackedSint64();
          int64_t last_id = 0;
          irs::containers::ReserveMore(dense_node_ids, ids.size());
          for (auto id : ids) {
            last_id += id;
            dense_node_ids.push_back(last_id);
          }
        } break;
        case 8: {  // Lats
          auto lats = dense_nodes.ReadPackedSint64();
          int64_t last_lat = 0;
          irs::containers::ReserveMore(dense_node_lats, lats.size());
          for (auto lat : lats) {
            last_lat += lat;
            dense_node_lats.push_back(last_lat);
          }
        } break;
        case 9: {  // Lons
          auto lons = dense_nodes.ReadPackedSint64();
          int64_t last_lon = 0;
          irs::containers::ReserveMore(dense_node_lons, lons.size());
          for (auto lon : lons) {
            last_lon += lon;
            dense_node_lons.push_back(last_lon);
          }
        } break;
        case 10: {  // Tags
          auto tags = dense_nodes.ReadPackedUint32();
          idx_t entry_offset = 0;
          for (auto tag : tags) {
            if (tag == 0) {
              auto len = dense_node_tags.size() - entry_offset;
              dense_node_tag_entries.push_back(list_entry_t{entry_offset, len});
              entry_offset = dense_node_tags.size();
            } else {
              dense_node_tags.push_back(tag);
            }
          }
        } break;
        default:
          dense_nodes.Skip();
      }
    }
  }

  void ScanWay(DataChunk& output, idx_t& index, idx_t capacity) {
    auto way = group_reader.ReadMessage();

    ProtobufReader::PackedUint32 key_iter;
    ProtobufReader::PackedUint32 val_iter;
    ProtobufReader::PackedSint64 ref_iter;

    while (way.Next()) {
      switch (way.Tag()) {
        case 1: {  // ID
          auto id = way.ReadInt64();
          FlatVector::GetDataMutable<uint8_t>(output.data[0])[index] = 1;
          FlatVector::GetDataMutable<int64_t>(output.data[1])[index] = id;
          FlatVector::SetNull(output.data[4], index, true);
          FlatVector::SetNull(output.data[5], index, true);
          FlatVector::SetNull(output.data[6], index, true);
          FlatVector::SetNull(output.data[7], index, true);
        } break;
        case 2: {  // Tag Keys
          key_iter = way.ReadPackedUint32();
        } break;
        case 3: {  // Tag Vals
          val_iter = way.ReadPackedUint32();
        } break;
        case 8: {  // Refs
          ref_iter = way.ReadPackedSint64();
        } break;
        default:
          way.Skip();
      }
    }
    if (!key_iter.empty() && !val_iter.empty()) {
      auto tag_count = key_iter.size();
      auto total_tags = ListVector::GetListSize(output.data[2]);
      ListVector::Reserve(output.data[2], total_tags + tag_count);
      ListVector::SetListSize(output.data[2], total_tags + tag_count);
      auto& tag_entry =
        FlatVector::GetDataMutable<list_entry_t>(output.data[2])[index];

      tag_entry.offset = total_tags;
      tag_entry.length = tag_count;

      auto& key_vector = MapVector::GetKeys(output.data[2]);
      auto& value_vector = MapVector::GetValues(output.data[2]);

      auto keys = key_iter.begin();
      auto vals = val_iter.begin();
      for (idx_t i = tag_entry.offset; i < tag_entry.offset + tag_count; i++) {
        FlatVector::GetDataMutable<string_t>(key_vector)[i] =
          StringVector::AddString(key_vector, string_table[*keys++]);
        FlatVector::GetDataMutable<string_t>(value_vector)[i] =
          StringVector::AddString(value_vector, string_table[*vals++]);
      }
    } else {
      FlatVector::SetNull(output.data[2], index, true);
    }

    if (!ref_iter.empty()) {
      auto ref_count = ref_iter.size();
      auto total_refs = ListVector::GetListSize(output.data[3]);
      ListVector::Reserve(output.data[3], total_refs + ref_count);
      ListVector::SetListSize(output.data[3], total_refs + ref_count);
      auto& ref_entry =
        FlatVector::GetDataMutable<list_entry_t>(output.data[3])[index];
      auto& ref_vector = ListVector::GetChildMutable(output.data[3]);
      ref_entry.offset = total_refs;
      ref_entry.length = ref_count;

      auto ref_data = FlatVector::GetDataMutable<int64_t>(ref_vector);

      int64_t last_ref = 0;
      for (auto ref : ref_iter) {
        last_ref += ref;
        ref_data[total_refs++] = last_ref;
      }
    } else {
      FlatVector::SetNull(output.data[3], index, true);
    }

    index++;
  }

  void ScanRelation(DataChunk& output, idx_t& index, idx_t capacity) {
    auto relation = group_reader.ReadMessage();

    ProtobufReader::PackedUint32 key_iter;
    ProtobufReader::PackedUint32 val_iter;
    ProtobufReader::PackedInt32 role_iter;
    ProtobufReader::PackedSint64 ref_iter;
    ProtobufReader::PackedInt32 type_iter;

    while (relation.Next()) {
      switch (relation.Tag()) {
        case 1: {  // ID
          auto id = relation.ReadInt64();
          FlatVector::GetDataMutable<uint8_t>(output.data[0])[index] = 2;
          FlatVector::GetDataMutable<int64_t>(output.data[1])[index] = id;
          FlatVector::SetNull(output.data[4], index, true);
          FlatVector::SetNull(output.data[5], index, true);
        } break;
        case 2: {  // Tag Keys
          key_iter = relation.ReadPackedUint32();
        } break;
        case 3: {  // Tag Vals
          val_iter = relation.ReadPackedUint32();
        } break;
        case 8: {  // Roles
          role_iter = relation.ReadPackedInt32();
        } break;
        case 9: {  // Refs
          ref_iter = relation.ReadPackedSint64();
        } break;
        case 10: {  // Types
          type_iter = relation.ReadPackedInt32();
        } break;
        default:
          relation.Skip();
      }
    }

    // Read tags
    if (!key_iter.empty() && !val_iter.empty()) {
      auto tag_count = key_iter.size();

      auto total_tags = ListVector::GetListSize(output.data[2]);
      ListVector::Reserve(output.data[2], total_tags + tag_count);
      ListVector::SetListSize(output.data[2], total_tags + tag_count);
      auto& tag_entry =
        FlatVector::GetDataMutable<list_entry_t>(output.data[2])[index];

      tag_entry.offset = total_tags;
      tag_entry.length = tag_count;

      auto& key_vector = MapVector::GetKeys(output.data[2]);
      auto& value_vector = MapVector::GetValues(output.data[2]);

      auto keys = key_iter.begin();
      auto vals = val_iter.begin();
      for (idx_t i = tag_entry.offset; i < tag_entry.offset + tag_count; i++) {
        FlatVector::GetDataMutable<string_t>(key_vector)[i] =
          StringVector::AddString(key_vector, string_table[*keys++]);
        FlatVector::GetDataMutable<string_t>(value_vector)[i] =
          StringVector::AddString(value_vector, string_table[*vals++]);
      }
    } else {
      FlatVector::SetNull(output.data[2], index, true);
    }

    // Roles
    if (!role_iter.empty()) {
      auto role_count = role_iter.size();

      auto total_roles = ListVector::GetListSize(output.data[6]);
      ListVector::Reserve(output.data[6], total_roles + role_count);
      ListVector::SetListSize(output.data[6], total_roles + role_count);
      auto& role_entry =
        FlatVector::GetDataMutable<list_entry_t>(output.data[6])[index];
      auto& role_vector = ListVector::GetChildMutable(output.data[6]);
      role_entry.offset = total_roles;
      role_entry.length = role_count;

      auto roles = role_iter.begin();
      for (idx_t i = role_entry.offset; i < role_entry.offset + role_count;
           i++) {
        auto& role_str = string_table[*roles++];
        if (role_str.empty()) {
          FlatVector::SetNull(role_vector, i, true);
        } else {
          FlatVector::GetDataMutable<string_t>(role_vector)[i] =
            StringVector::AddString(role_vector, role_str);
        }
      }
    } else {
      FlatVector::SetNull(output.data[6], index, true);
    }

    // Refs
    if (!ref_iter.empty()) {
      auto ref_count = ref_iter.size();

      auto total_refs = ListVector::GetListSize(output.data[3]);
      ListVector::Reserve(output.data[3], total_refs + ref_count);
      ListVector::SetListSize(output.data[3], total_refs + ref_count);
      auto& ref_entry =
        FlatVector::GetDataMutable<list_entry_t>(output.data[3])[index];
      auto& ref_vector = ListVector::GetChildMutable(output.data[3]);
      ref_entry.offset = total_refs;
      ref_entry.length = ref_count;

      auto ref_data = FlatVector::GetDataMutable<int64_t>(ref_vector);

      int64_t last_ref = 0;
      for (auto ref : ref_iter) {
        last_ref += ref;
        ref_data[total_refs++] = last_ref;
      }
    } else {
      FlatVector::SetNull(output.data[3], index, true);
    }

    // Types
    if (!type_iter.empty()) {
      auto type_count = type_iter.size();

      auto total_types = ListVector::GetListSize(output.data[7]);
      ListVector::Reserve(output.data[7], total_types + type_count);
      ListVector::SetListSize(output.data[7], total_types + type_count);
      auto& type_entry =
        FlatVector::GetDataMutable<list_entry_t>(output.data[7])[index];
      auto& type_vector = ListVector::GetChildMutable(output.data[7]);
      type_entry.offset = total_types;
      type_entry.length = type_count;

      auto type_data = FlatVector::GetDataMutable<uint8_t>(type_vector);
      for (auto type : type_iter) {
        type_data[total_types++] = (uint8_t)type;
      }
    } else {
      FlatVector::SetNull(output.data[7], index, true);
    }

    index++;
  }

  // Returns true if done (all dense nodes have been read)
  bool ScanDenseNodes(DataChunk& output, idx_t& index, idx_t capacity) {
    // Write multiple nodes at once as long as we have capacity
    auto nodes_to_write = capacity - index;
    auto nodes_to_read =
      std::min(nodes_to_write, dense_node_ids.size() - dense_node_index);

    auto kind_data = FlatVector::GetDataMutable<uint8_t>(output.data[0]);
    auto id_data = FlatVector::GetDataMutable<int64_t>(output.data[1]);
    auto lat_data = FlatVector::GetDataMutable<double>(output.data[4]);
    auto lon_data = FlatVector::GetDataMutable<double>(output.data[5]);

    for (idx_t i = 0; i < nodes_to_read; i++) {
      auto id = dense_node_ids[dense_node_index];

      id_data[index] = id;
      kind_data[index] = 0;
      lat_data[index] =
        0.000000001 *
        (lat_offset + (granularity * dense_node_lats[dense_node_index]));
      lon_data[index] =
        0.000000001 *
        (lon_offset + (granularity * dense_node_lons[dense_node_index]));

      // Do we have tags in this block?
      if (!dense_node_tags.empty()) {
        auto entry = dense_node_tag_entries[dense_node_index];
        if (entry.length != 0) {
          // Dense nodes tags are stored as a list of key/value pairs,
          // therefore we need to divide the length by 2 to get the number of
          // tags
          auto tag_count = entry.length / 2;

          auto total_tags = ListVector::GetListSize(output.data[2]);
          ListVector::Reserve(output.data[2], total_tags + tag_count);
          ListVector::SetListSize(output.data[2], total_tags + tag_count);
          auto& tag_entry =
            FlatVector::GetDataMutable<list_entry_t>(output.data[2])[index];

          tag_entry.offset = total_tags;
          tag_entry.length = tag_count;

          auto& key_vector = MapVector::GetKeys(output.data[2]);
          auto& value_vector = MapVector::GetValues(output.data[2]);

          idx_t t = entry.offset;
          idx_t r = tag_entry.offset;
          for (idx_t i = 0; i < tag_count; i++) {
            auto key_id = dense_node_tags[t];
            auto val_id = dense_node_tags[t + 1];

            FlatVector::GetDataMutable<string_t>(key_vector)[r] =
              StringVector::AddString(key_vector, string_table[key_id]);
            FlatVector::GetDataMutable<string_t>(value_vector)[r] =
              StringVector::AddString(value_vector, string_table[val_id]);

            t += 2;
            r += 1;
          }
        } else {
          FlatVector::SetNull(output.data[2], index, true);
        }
      } else {
        FlatVector::SetNull(output.data[2], index, true);
      }
      FlatVector::SetNull(output.data[3], index, true);

      // No ref types or roles for dense nodes
      FlatVector::SetNull(output.data[6], index, true);
      FlatVector::SetNull(output.data[7], index, true);

      dense_node_index++;
      index++;
    }
    if (dense_node_index >= dense_node_ids.size()) {
      return true;
    }
    return false;
  }
};

std::unique_ptr<LocalTableFunctionState> InitLocal(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  auto& global = downCast<GlobalState>(*global_state);
  const auto blob = global.GetNextBlob(context.client);
  if (blob == nullptr) {
    return nullptr;
  }
  auto result = std::make_unique<LocalState>();
  result->SetBlock(DecompressBlob(context.client, *blob, result->decompressor));
  return std::move(result);
}

void Execute(ClientContext& context, TableFunctionInput& input,
             DataChunk& output) {
  if (input.local_state == nullptr) {
    return;
  }

  // auto &bind_data = (BindData &)*input.bind_data;
  auto& global_state = downCast<GlobalState>(*input.global_state);
  auto& local_state = downCast<LocalState>(*input.local_state);

  idx_t row_id = 0;
  idx_t capacity = STANDARD_VECTOR_SIZE;

  while (row_id < capacity) {
    bool done = local_state.TryRead(output, row_id, capacity);
    if (done) {
      auto next = global_state.GetNextBlob(context);
      if (next.get() == nullptr) {
        break;
      }
      auto next_block =
        DecompressBlob(context, *next, local_state.decompressor);
      local_state.SetBlock(std::move(next_block));
    }
  }
  output.SetCardinalityUnsafe(row_id);
}

double Progress(ClientContext& context, const FunctionData* bind_data,
                const GlobalTableFunctionState* global_state) {
  const auto& state = downCast<GlobalState>(*global_state);
  return state.GetProgress();
}

OperatorPartitionData GetPartitionData(ClientContext& context,
                                       TableFunctionGetPartitionInput& input) {
  if (input.partition_info.RequiresPartitionColumns()) {
    throw InternalException(
      "ST_ReadOSM::GetPartitionData: partition columns not supported");
  }
  auto& state = downCast<LocalState>(*input.local_state);
  return OperatorPartitionData(state.block->block_idx);
}

//------------------------------------------------------------------------------
// Documentation
//------------------------------------------------------------------------------

constexpr const char* DOC_DESCRIPTION = R"(
    The `ST_ReadOsm()` table function enables reading compressed OpenStreetMap data directly from a `.osm.pbf` file.

    This function uses multithreading and zero-copy protobuf parsing which makes it a lot faster than using the `ST_Read()` OSM driver, however it only outputs the raw OSM data (Nodes, Ways, Relations), without constructing any geometries. For simple node entities (like PoI's) you can trivially construct POINT geometries, but it is also possible to construct LINESTRING and POLYGON geometries by manually joining refs and nodes together in SQL, although with available memory usually being a limiting factor.
    The `ST_ReadOSM()` function also provides a "replacement scan" to enable reading from a file directly as if it were a table. This is just syntax sugar for calling `ST_ReadOSM()` though. Example:

    ```sql
    SELECT * FROM 'tmp/data/germany.osm.pbf' LIMIT 5;
    ```
)";

constexpr const char* DOC_EXAMPLE = R"(
    SELECT *
    FROM ST_ReadOSM('tmp/data/germany.osm.pbf')
    WHERE tags['highway'] != []
    LIMIT 5;
    ----
    ┌──────────────────────┬────────┬──────────────────────┬─────────┬────────────────────┬────────────┬───────────┬────────────────────────┐
    │         kind         │   id   │         tags         │  refs   │        lat         │    lon     │ ref_roles │       ref_types        │
    │ enum('node', 'way'...│ int64  │ map(varchar, varch...│ int64[] │       double       │   double   │ varchar[] │ enum('node', 'way', ...│
    ├──────────────────────┼────────┼──────────────────────┼─────────┼────────────────────┼────────────┼───────────┼────────────────────────┤
    │ node                 │ 122351 │ {bicycle=yes, butt...│         │         53.5492951 │   9.977553 │           │                        │
    │ node                 │ 122397 │ {crossing=no, high...│         │ 53.520990100000006 │ 10.0156924 │           │                        │
    │ node                 │ 122493 │ {TMC:cid_58:tabcd_...│         │ 53.129614600000004 │  8.1970173 │           │                        │
    │ node                 │ 123566 │ {highway=traffic_s...│         │ 54.617268200000005 │  8.9718171 │           │                        │
    │ node                 │ 125801 │ {TMC:cid_58:tabcd_...│         │ 53.070685000000005 │  8.7819939 │           │                        │
    └──────────────────────┴────────┴──────────────────────┴─────────┴────────────────────┴────────────┴───────────┴────────────────────────┘
)";

}  // namespace

//------------------------------------------------------------------------------
//  Register
//------------------------------------------------------------------------------
void RegisterOSMModule(BuiltinFunctions& loader) {
  FunctionSignature signature;
  signature.AddPositionalOnly("path", LogicalType::VARCHAR)
    .WithTypedKwargs("options", [](TypedKwargs& options) {
      options.Add("file_compression", LogicalType::VARCHAR);
    });
  TableFunction read("ST_ReadOSM", std::move(signature), Execute, Bind,
                     InitGlobal, InitLocal);

  read.get_partition_data = GetPartitionData;
  read.table_scan_progress = Progress;

  FunctionBuilder::RegisterTable(loader, TableFunctionSet(std::move(read)),
                                 DOC_DESCRIPTION, DOC_EXAMPLE);
}

}  // namespace duckdb
