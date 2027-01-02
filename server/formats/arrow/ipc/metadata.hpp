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

#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/io/files/file_range.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/flatbuffer.hpp"
#include "server/formats/arrow/format.hpp"
#include "server/formats/arrow/schema_util.hpp"
#include "server/formats/arrow/wrapper.hpp"

namespace duckdb {

class BlockDecompressor;
struct ArrowIpcDictionaries;

enum class ArrowIpcMessageType : uint8_t {
  NONE = 0,
  SCHEMA = 1,
  DICTIONARY_BATCH = 2,
  RECORD_BATCH = 3,
  TENSOR = 4,
  SPARSE_TENSOR = 5,
};

enum class ArrowIpcCodec : uint8_t {
  NONE,
  LZ4_FRAME,
  ZSTD,
};

enum class BlockCodec : uint8_t;

//! The block codec of a compressed IPC body
BlockCodec ArrowIpcBlockCodec(ArrowIpcCodec codec);

enum class ArrowIpcValidation : uint8_t {
  //! Buffer spans, buffer sizes and child lengths, which bound every read a
  //! consumer makes by offset and length
  MINIMAL,
  //! Also the values that address other data: offsets, views, union type ids
  //! and offsets, run ends
  FULL,
};

inline constexpr uint32_t ARROW_IPC_CONTINUATION = 0xFFFFFFFF;

struct ArrowIpcMessagePrefix {
  uint32_t continuation_token;
  int32_t metadata_size;
};

static constexpr int16_t ARROW_IPC_METADATA_V4 = 3;
static constexpr int16_t ARROW_IPC_METADATA_V5 = 4;

//! A message of the file format, as its footer lists it
struct ArrowIpcBlock {
  int64_t offset;
  int32_t metadata_length;
  int32_t padding;
  int64_t body_length;
};
static_assert(sizeof(ArrowIpcBlock) == 24,
              "ArrowIpcBlock is the footer's Block struct");

struct ArrowIpcBufferSpan {
  int64_t offset;
  int64_t length;
};

struct ArrowIpcFieldNode {
  int64_t length;
  int64_t null_count;
};

//! The bytes of a message body and what keeps them alive
struct ArrowIpcBody {
  std::shared_ptr<void> owner;
  const_data_ptr_t data = nullptr;
  idx_t size = 0;
};

//! A decoded message header. It points into the metadata bytes, which must
//! outlive it
struct ArrowIpcMessage {
  //! Parses and checks the FlatBuffer of a message's metadata
  static ArrowIpcMessage Parse(const_data_ptr_t metadata, idx_t size);

  ArrowIpcMessageType type = ArrowIpcMessageType::NONE;
  int16_t version = 0;
  ArrowIpcCodec codec = ArrowIpcCodec::NONE;
  bool is_delta = false;
  int64_t body_length = 0;
  //! The Schema table of a SCHEMA message
  FlatBufferTable schema;
  //! Of a RECORD_BATCH, or of the batch a DICTIONARY_BATCH carries
  int64_t length = 0;
  FlatBufferVector nodes;
  FlatBufferVector buffers;
  FlatBufferVector variadic_counts;
  //! Of a DICTIONARY_BATCH
  int64_t dictionary_id = 0;

  idx_t NodeCount() const { return nodes.Size(); }
  ArrowIpcFieldNode Node(idx_t i) const {
    ArrowIpcFieldNode node;
    memcpy(&node, nodes.Element(i), sizeof(node));
    return node;
  }
  idx_t BufferCount() const { return buffers.Size(); }
  ArrowIpcBufferSpan Buffer(idx_t i) const {
    ArrowIpcBufferSpan span;
    memcpy(&span, buffers.Element(i), sizeof(span));
    return span;
  }
};

//! A schema as the Arrow C data interface describes it, with what the IPC
//! format adds
struct ArrowIpcSchema {
  ArrowSchemaWrapper schema;
  bool big_endian = false;
  bool dictionary_replacement = false;
  //! The dictionary id of each dictionary encoded field, in the order
  //! ArrowIpcFieldTree visits them
  std::vector<int64_t> dictionary_ids;
};

//! Decodes a Schema table, the one of a SCHEMA message or of a file's footer
ArrowIpcSchema ArrowIpcDecodeSchema(FlatBufferTable schema);

struct ArrowIpcFooter {
  ArrowIpcSchema schema;
  int16_t version = 0;
  irs::TrackedVector<ArrowIpcBlock> dictionaries;
  irs::TrackedVector<ArrowIpcBlock> record_batches;
};

//! Decodes a file's footer FlatBuffer
ArrowIpcFooter ArrowIpcDecodeFooter(const_data_ptr_t data, idx_t size);
//! Decodes only the schema of a file's footer FlatBuffer, without its block
//! lists
ArrowIpcSchema ArrowIpcDecodeFooterSchema(const_data_ptr_t data, idx_t size);

//! The physical layout of a field's array
enum class ArrowIpcLayout : uint8_t {
  NULL_TYPE,
  BOOLEAN,
  FIXED,
  BINARY,
  LARGE_BINARY,
  VIEW,
  LIST,
  LARGE_LIST,
  LIST_VIEW,
  LARGE_LIST_VIEW,
  FIXED_LIST,
  STRUCT,
  SPARSE_UNION,
  DENSE_UNION,
  RUN_END,
};

struct ArrowIpcField {
  ArrowIpcLayout layout;
  ArrowFormatKind kind;
  //! Bytes per value of a FIXED field, values per list of a FIXED_LIST
  idx_t width = 0;
  //! How a big endian value of a FIXED field is swapped: bytes per swapped
  //! word, 0 for none, width for whole
  idx_t swap = 0;
  //! The buffers the IPC format writes for it, variadic ones aside
  idx_t ipc_buffers = 0;
  std::vector<idx_t> children;
  std::vector<int8_t> union_type_ids;
  //! Of a dictionary encoded field: its dictionary id and the tree of its
  //! values
  int64_t dictionary_id = -1;
  idx_t dictionary_tree = DConstants::INVALID_INDEX;
  //! Nodes, buffers and view fields of the field and everything below it
  idx_t subtree_nodes = 1;
  idx_t subtree_buffers = 0;
  idx_t subtree_views = 0;
  std::string format;
};

//! The fields of a schema in the order of a record batch's nodes, and the trees
//! of their dictionaries' values
class ArrowIpcFieldTree {
 public:
  ArrowIpcFieldTree(const ArrowSchema& schema,
                    std::span<const int64_t> dictionary_ids);

  //! The record batch struct, whose children are the top level columns
  const ArrowIpcField& Root() const { return fields[roots[0]]; }
  const ArrowIpcField& Field(idx_t index) const { return fields[index]; }
  idx_t DictionaryRoot(idx_t tree) const { return roots[tree]; }
  //! The tree of the dictionary with this id, invalid if no field uses it
  idx_t DictionaryTree(int64_t id) const;

 private:
  idx_t Add(const ArrowSchema& schema, std::span<const int64_t> dictionary_ids,
            idx_t& next_dictionary);

  std::vector<ArrowIpcField> fields;
  std::vector<idx_t> roots;
  irs::containers::FlatHashMap<int64_t, idx_t> dictionary_trees;
};

//! Decodes the record batches and dictionaries of one schema into Arrow C
//! arrays whose buffers point into the bodies, except buffers it decompresses
//! or byte swaps
class ArrowIpcDecoder {
 public:
  ArrowIpcDecoder(const ArrowIpcSchema& schema, Allocator& allocator);
  ~ArrowIpcDecoder();

  void SetValidation(ArrowIpcValidation level) { validation = level; }
  bool BigEndian() const { return big_endian; }
  const ArrowIpcFieldTree& Tree() const { return tree; }

  //! Decodes a DICTIONARY_BATCH into the dictionaries the following batches use
  void DecodeDictionary(const ArrowIpcMessage& message,
                        const ArrowIpcBody& body);
  //! Decodes a RECORD_BATCH as a struct of the given top level columns in their
  //! order, of all columns if empty
  void DecodeBatch(const ArrowIpcMessage& message, const ArrowIpcBody& body,
                   std::span<const idx_t> columns, ArrowArray& out);
  //! Checks the values that address other data (offsets, views, union ids and
  //! offsets, run ends, dictionary indices) of a batch this decoder made with
  //! these columns, or of a slice of its columns. Decoding does it with FULL
  //! validation
  void Validate(const ArrowArray& batch, std::span<const idx_t> columns) const;
  //! The length of a RECORD_BATCH once a top level column's own buffers are
  //! checked to hold it; of the body it reads only the length prefixes of
  //! compressed buffers
  int64_t CountedLength(const ArrowIpcMessage& message,
                        const ArrowIpcBody& body, idx_t column) const;
  //! The body ranges [begin, end) the buffers of these top level columns occupy
  void ColumnRanges(const ArrowIpcMessage& message,
                    std::span<const idx_t> columns,
                    std::vector<FileRange>& ranges) const;

  //! The dictionaries decoded so far, which decoders of the same stream share
  const std::shared_ptr<ArrowIpcDictionaries>& Dictionaries() const {
    return dictionaries;
  }
  void ShareDictionaries(std::shared_ptr<ArrowIpcDictionaries> shared) {
    dictionaries = std::move(shared);
  }

 private:
  struct State;
  struct ColumnStart {
    idx_t node;
    idx_t buffer;
    idx_t variadic;
  };
  void ColumnStarts(const ArrowIpcMessage& message,
                    std::span<const idx_t> columns,
                    std::vector<ColumnStart>& starts) const;
  void DecodeColumn(const ArrowIpcMessage& message, const ArrowIpcBody& body,
                    idx_t column, const ColumnStart& start, ArrowArray& out);
  void Decode(const ArrowIpcMessage& message, const ArrowIpcBody& body,
              idx_t field, State& state, ArrowArray& out);
  void SkipField(idx_t field, State& state) const;
  void ValidateField(idx_t field, const ArrowArray& array, int64_t offset,
                     int64_t length, idx_t depth) const;

  ArrowIpcFieldTree tree;
  Allocator& allocator;
  bool big_endian;
  ArrowIpcValidation validation = ArrowIpcValidation::FULL;
  std::shared_ptr<ArrowIpcDictionaries> dictionaries;
  std::unique_ptr<BlockDecompressor> decompressor;
};

//! A buffer of a record batch as the IPC format writes it
struct ArrowIpcBatchBuffer {
  const_data_ptr_t data;
  idx_t size;
  //! A validity bitmap, size 0 when the field has no nulls and the bitmap is
  //! left out
  bool validity;
  int64_t field_length;
};

struct ArrowIpcCollectedBatch {
  int64_t length = 0;
  std::vector<ArrowIpcFieldNode> nodes;
  std::vector<ArrowIpcBatchBuffer> buffers;
};

//! Encodes a schema's messages: the schema, record batches made by
//! ArrowAppender, and a file's footer
class ArrowIpcEncoder {
 public:
  //! Throws for a type the writer does not encode
  explicit ArrowIpcEncoder(const ArrowSchema& schema) : tree(schema, {}) {}

  const ArrowIpcFieldTree& Tree() const { return tree; }
  //! Lists the nodes and buffers of a batch (a struct array), leaving out the
  //! bitmaps of fields without nulls
  void Collect(const ArrowArray& batch, ArrowIpcCollectedBatch& out) const;

  //! The SCHEMA message, encapsulated; a compressed body is listed among the
  //! schema's features
  static std::string EncodeSchema(const ArrowSchema& schema,
                                  bool compressed_body = false);
  //! The RECORD_BATCH message, encapsulated, for the spans its buffers take in
  //! the body
  static std::string EncodeBatch(const ArrowIpcCollectedBatch& batch,
                                 std::span<const ArrowIpcBufferSpan> spans,
                                 ArrowIpcCodec codec, int64_t body_length);
  //! The footer FlatBuffer of the file format
  static std::string EncodeFooter(const ArrowSchema& schema,
                                  std::span<const ArrowIpcBlock> record_batches,
                                  bool compressed_body = false);
  //! The end of stream marker
  static std::string EndOfStream();

 private:
  void CollectField(const ArrowArray& array, idx_t field,
                    ArrowIpcCollectedBatch& out) const;

  ArrowIpcFieldTree tree;
};

//! Encapsulates a FlatBuffer as a message: continuation token, padded length,
//! the bytes and the padding
std::string ArrowIpcEncapsulate(std::string_view flatbuffer);

}  // namespace duckdb
