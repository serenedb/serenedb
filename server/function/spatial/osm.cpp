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

#include "server/function/spatial/osm.hpp"

#include <absl/base/internal/endian.h>

#include <optional>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/protobuf.hpp"
#include "server/formats/rows/input.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/util/function_builder.hpp"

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
  names.emplace_back("kind");

  return_types.emplace_back(LogicalType::BIGINT);
  names.emplace_back("id");

  return_types.push_back(
    LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
  names.emplace_back("tags");

  return_types.push_back(LogicalType::LIST(LogicalType::BIGINT));
  names.emplace_back("refs");

  return_types.emplace_back(LogicalType::DOUBLE);
  names.emplace_back("lat");

  return_types.emplace_back(LogicalType::DOUBLE);
  names.emplace_back("lon");

  return_types.push_back(LogicalType::LIST(LogicalType::VARCHAR));
  names.emplace_back("ref_roles");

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
  names.emplace_back("ref_types");

  if (input.inputs[0].IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("ST_ReadOSM cannot take NULL as a file path parameter"));
  }
  // Create bind data
  return std::make_unique<BindData>(
    TableFunctionFileBindInput::GetFile(context, input));
}

enum class FileBlockType {
  Header,
  Data,
};

enum class ElementType : uint8_t {
  NODE,
  WAY,
  RELATION,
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
  if (blob_uncompressed_size <= 0 ||
      blob_uncompressed_size >= 32 * 1024 * 1024) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid uncompressed size ",
                            blob_uncompressed_size, " in Blob"));
  }
  reader.Next(3);
  auto view = reader.ReadView();
  if (static_cast<idx_t>(blob_uncompressed_size) >
      MaxUncompressedLength(BlockCodec::ZLIB, view.size())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid uncompressed size ",
                            blob_uncompressed_size, " in Blob"));
  }

  auto uncompressed_handle =
    buffer_manager.GetBufferAllocator().Allocate(blob_uncompressed_size);
  std::string error;
  if (!decompressor.TryDecompress(
        BlockCodec::ZLIB, const_data_ptr_cast(view.data()), view.size(),
        uncompressed_handle.get(), blob_uncompressed_size, error)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Failed to inflate zlib: ", error));
  }

  return std::make_unique<FileBlock>(blob.type, std::move(uncompressed_handle),
                                     blob_uncompressed_size, blob.blob_idx);
};

class GlobalState final : public GlobalTableFunctionState {
  absl::Mutex lock;
  std::unique_ptr<FileHandle> handle;
  idx_t file_size;
  bool done{false};
  idx_t blob_index{0};
  std::atomic<idx_t> bytes_read;
  idx_t max_threads;

  bool ReadPart(data_ptr_t target, idx_t size, const char* part,
                bool allow_eof = false) {
    const auto count = ReadUpTo(*handle, target, size);
    if (count != size) {
      if (allow_eof && !count) {
        return false;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Unexpected end of file when reading ", part));
    }
    bytes_read += size;
    return true;
  }

 public:
  GlobalState(std::unique_ptr<FileHandle> handle, idx_t file_size,
              idx_t max_threads)
    : handle(std::move(handle)),
      file_size(file_size),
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Invalid OSM BlobHeader length"));
    }

    // Read the BlobHeader
    auto header_buffer = ReadPart(context, header_length, "BlobHeader");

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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Unexpected fileblock type in Blob"));
    }
    // 3 - size of the next blob
    reader.Next(3);
    auto blob_length = reader.ReadInt32();  // size of the next blob

    // Sanity check
    constexpr int32_t max_serialized_blob = 64 * 1024 * 1024;
    if (blob_length <= 0 || blob_length > max_serialized_blob) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Invalid OSM Blob length"));
    }

    // Read the Blob
    auto blob_buffer = ReadPart(context, blob_length, "Blob");

    return std::make_unique<OsmBlob>(type, std::move(blob_buffer), blob_length,
                                     blob_index++);
  }

 private:
  AllocatedData ReadPart(ClientContext& context, int32_t length,
                         const char* part) {
    const auto size = static_cast<idx_t>(length);
    if (file_size && size > file_size - bytes_read.load()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Unexpected end of file when reading ", part));
    }
    auto data =
      BufferManager::GetBufferManager(context).GetBufferAllocator().Allocate(
        size);
    ReadPart(data.get(), size, part);
    return data;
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("First blob in file is not a header"));
  }

  return std::move(global_state);
}

struct LocalState final : LocalTableFunctionState {
  BlockDecompressor decompressor;
  int32_t granularity;
  std::unique_ptr<FileBlock> block;
  std::vector<std::string> string_table;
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
    while (reader_copy.Next()) {
      switch (reader_copy.Tag()) {
        case 17:
          granularity = reader_copy.ReadInt32();
          break;
        case 19:
          lat_offset = reader_copy.ReadInt64();
          break;
        case 20:
          lon_offset = reader_copy.ReadInt64();
          break;
        default:
          reader_copy.Skip();
      }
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

  const std::string& String(uint32_t index) const {
    if (index >= string_table.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("An OSM block uses string ", index,
                              " of a table of ", string_table.size()));
    }
    return string_table[index];
  }

  double Degrees(int64_t offset, int64_t value) const {
    return 0.000000001 *
           (static_cast<double>(offset) +
            static_cast<double>(granularity) * static_cast<double>(value));
  }

  static void DecodeDeltas(const ProtobufReader::PackedSint64& deltas,
                           int64_t* values) {
    uint64_t value = 0;
    for (const auto delta : deltas) {
      value += static_cast<uint64_t>(delta);
      *values++ = static_cast<int64_t>(value);
    }
  }

  static void ReadDeltas(ProtobufReader& reader, std::vector<int64_t>& values) {
    const auto deltas = reader.ReadPackedSint64();
    values.resize(deltas.size());
    DecodeDeltas(deltas, values.data());
  }

  static idx_t AppendList(Vector& list, idx_t row, idx_t count) {
    const auto offset = ListVector::GetListSize(list);
    ListVector::Reserve(list, offset + count);
    ListVector::SetListSize(list, offset + count);
    FlatVector::GetDataMutable<list_entry_t>(list)[row] = {offset, count};
    return offset;
  }

  static void WriteId(DataChunk& output, idx_t row, ElementType type,
                      std::optional<int64_t> id) {
    if (!id) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("An OSM element has no id"));
    }
    FlatVector::GetDataMutable<uint8_t>(output.data[0])[row] =
      static_cast<uint8_t>(type);
    FlatVector::GetDataMutable<int64_t>(output.data[1])[row] = *id;
  }

  void WriteTag(Vector& tags, idx_t position, uint32_t key,
                uint32_t value) const {
    auto& keys = MapVector::GetKeys(tags);
    auto& values = MapVector::GetValues(tags);
    FlatVector::GetDataMutable<string_t>(keys)[position] =
      StringVector::AddString(keys, String(key));
    FlatVector::GetDataMutable<string_t>(values)[position] =
      StringVector::AddString(values, String(value));
  }

  void WriteTags(Vector& tags, idx_t row,
                 const ProtobufReader::PackedUint32& keys,
                 const ProtobufReader::PackedUint32& values) const {
    const auto count = keys.size();
    if (count != values.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("An OSM element has ", count, " tag keys and ",
                              values.size(), " tag values"));
    }
    if (count == 0) {
      FlatVector::SetNull(tags, row, true);
      return;
    }
    auto position = AppendList(tags, row, count);
    auto value = values.begin();
    for (const auto key : keys) {
      WriteTag(tags, position++, key, *value);
      ++value;
    }
  }

  static void WriteRefs(Vector& refs, idx_t row,
                        const ProtobufReader::PackedSint64& deltas) {
    if (deltas.empty()) {
      FlatVector::SetNull(refs, row, true);
      return;
    }
    const auto position = AppendList(refs, row, deltas.size());
    DecodeDeltas(deltas, FlatVector::GetDataMutable<int64_t>(
                           ListVector::GetChildMutable(refs)) +
                           position);
  }

  void ScanNode(DataChunk& output, idx_t& index, idx_t capacity) {
    auto node = group_reader.ReadMessage();

    std::optional<int64_t> id;
    std::optional<int64_t> lat;
    std::optional<int64_t> lon;
    ProtobufReader::PackedUint32 key_iter;
    ProtobufReader::PackedUint32 val_iter;

    while (node.Next()) {
      switch (node.Tag()) {
        case 1: {  // ID
          id = node.ReadSint64();
        } break;
        case 2: {  // Tag Keys
          key_iter = node.ReadPackedUint32();
        } break;
        case 3: {  // Tag Vals
          val_iter = node.ReadPackedUint32();
        } break;
        case 8: {  // Lat
          lat = node.ReadSint64();
        } break;
        case 9: {  // Lon
          lon = node.ReadSint64();
        } break;
        default:
          node.Skip();
      }
    }
    if (!lat || !lon) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("An OSM node has no coordinates"));
    }

    WriteId(output, index, ElementType::NODE, id);
    WriteTags(output.data[2], index, key_iter, val_iter);
    FlatVector::GetDataMutable<double>(output.data[4])[index] =
      Degrees(lat_offset, *lat);
    FlatVector::GetDataMutable<double>(output.data[5])[index] =
      Degrees(lon_offset, *lon);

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
          ReadDeltas(dense_nodes, dense_node_ids);
        } break;
        case 8: {  // Lats
          ReadDeltas(dense_nodes, dense_node_lats);
        } break;
        case 9: {  // Lons
          ReadDeltas(dense_nodes, dense_node_lons);
        } break;
        case 10: {  // Tags
          auto tags = dense_nodes.ReadPackedUint32();
          idx_t entry_offset = 0;
          for (auto tag : tags) {
            if (tag == 0) {
              auto len = dense_node_tags.size() - entry_offset;
              if (len % 2 != 0) {
                THROW_SQL_ERROR(
                  ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                  ERR_MSG("An OSM node has a tag without a value"));
              }
              dense_node_tag_entries.emplace_back(entry_offset, len);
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

    const auto nodes = dense_node_ids.size();
    if (dense_node_lats.size() != nodes || dense_node_lons.size() != nodes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("An OSM block has ", nodes, " dense nodes, ",
                              dense_node_lats.size(), " latitudes and ",
                              dense_node_lons.size(), " longitudes"));
    }
    if (!dense_node_tags.empty() && dense_node_tag_entries.size() != nodes) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("An OSM block has ", nodes, " dense nodes and the tags of ",
                dense_node_tag_entries.size()));
    }
  }

  void ScanWay(DataChunk& output, idx_t& index, idx_t capacity) {
    auto way = group_reader.ReadMessage();

    std::optional<int64_t> id;
    ProtobufReader::PackedUint32 key_iter;
    ProtobufReader::PackedUint32 val_iter;
    ProtobufReader::PackedSint64 ref_iter;

    while (way.Next()) {
      switch (way.Tag()) {
        case 1: {  // ID
          id = way.ReadInt64();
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

    WriteId(output, index, ElementType::WAY, id);
    WriteTags(output.data[2], index, key_iter, val_iter);
    WriteRefs(output.data[3], index, ref_iter);
    FlatVector::SetNull(output.data[4], index, true);
    FlatVector::SetNull(output.data[5], index, true);
    FlatVector::SetNull(output.data[6], index, true);
    FlatVector::SetNull(output.data[7], index, true);

    index++;
  }

  void ScanRelation(DataChunk& output, idx_t& index, idx_t capacity) {
    auto relation = group_reader.ReadMessage();

    std::optional<int64_t> id;
    ProtobufReader::PackedUint32 key_iter;
    ProtobufReader::PackedUint32 val_iter;
    ProtobufReader::PackedInt32 role_iter;
    ProtobufReader::PackedSint64 ref_iter;
    ProtobufReader::PackedInt32 type_iter;

    while (relation.Next()) {
      switch (relation.Tag()) {
        case 1: {  // ID
          id = relation.ReadInt64();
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

    WriteId(output, index, ElementType::RELATION, id);
    WriteTags(output.data[2], index, key_iter, val_iter);
    WriteRefs(output.data[3], index, ref_iter);
    FlatVector::SetNull(output.data[4], index, true);
    FlatVector::SetNull(output.data[5], index, true);

    // Roles
    if (!role_iter.empty()) {
      auto position = AppendList(output.data[6], index, role_iter.size());
      auto& role_vector = ListVector::GetChildMutable(output.data[6]);
      for (const auto role : role_iter) {
        auto& role_str = String(static_cast<uint32_t>(role));
        if (role_str.empty()) {
          FlatVector::SetNull(role_vector, position, true);
        } else {
          FlatVector::GetDataMutable<string_t>(role_vector)[position] =
            StringVector::AddString(role_vector, role_str);
        }
        position++;
      }
    } else {
      FlatVector::SetNull(output.data[6], index, true);
    }

    // Types
    if (!type_iter.empty()) {
      auto position = AppendList(output.data[7], index, type_iter.size());
      auto type_data = FlatVector::GetDataMutable<uint8_t>(
        ListVector::GetChildMutable(output.data[7]));
      for (const auto type : type_iter) {
        if (type < 0 || type > static_cast<int32_t>(ElementType::RELATION)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
            ERR_MSG("An OSM relation has a member of the unknown type ", type));
        }
        type_data[position++] = static_cast<uint8_t>(type);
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
      kind_data[index] = static_cast<uint8_t>(ElementType::NODE);
      lat_data[index] = Degrees(lat_offset, dense_node_lats[dense_node_index]);
      lon_data[index] = Degrees(lon_offset, dense_node_lons[dense_node_index]);

      // Do we have tags in this block?
      if (!dense_node_tags.empty()) {
        auto entry = dense_node_tag_entries[dense_node_index];
        if (entry.length != 0) {
          // Dense nodes tags are stored as a list of key/value pairs,
          // therefore we need to divide the length by 2 to get the number of
          // tags
          auto position = AppendList(output.data[2], index, entry.length / 2);
          for (idx_t t = entry.offset; t < entry.offset + entry.length;
               t += 2) {
            WriteTag(output.data[2], position++, dense_node_tags[t],
                     dense_node_tags[t + 1]);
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
  if (!blob) {
    return nullptr;
  }
  auto result = std::make_unique<LocalState>();
  result->SetBlock(DecompressBlob(context.client, *blob, result->decompressor));
  return std::move(result);
}

void Execute(ClientContext& context, TableFunctionInput& input,
             DataChunk& output) {
  if (!input.local_state) {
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
      if (!next) {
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ST_ReadOSM::GetPartitionData: partition columns not supported"));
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
