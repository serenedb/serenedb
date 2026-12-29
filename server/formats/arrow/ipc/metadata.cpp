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

#include "server/formats/arrow/ipc/metadata.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <cstring>
#include <ranges>

#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

BlockCodec ArrowIpcBlockCodec(ArrowIpcCodec codec) {
  switch (codec) {
    case ArrowIpcCodec::ZSTD:
      return BlockCodec::ZSTD;
    case ArrowIpcCodec::LZ4_FRAME:
      return BlockCodec::LZ4_FRAME;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("an uncompressed Arrow IPC body has no block codec"));
  }
}

const char* ArrowIpcCodecName(ArrowIpcCodec codec) {
  switch (codec) {
    case ArrowIpcCodec::ZSTD:
      return "zstd";
    case ArrowIpcCodec::LZ4_FRAME:
      return "lz4";
    default:
      return "uncompressed";
  }
}

namespace {

[[noreturn]] void ThrowIpc(std::string_view message,
                           int errcode = ERRCODE_BAD_COPY_FILE_FORMAT) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("Arrow IPC: ", message));
}

enum MessageField : idx_t {
  MESSAGE_VERSION,
  MESSAGE_HEADER_TYPE,
  MESSAGE_HEADER,
  MESSAGE_BODY_LENGTH,
};
enum SchemaField : idx_t {
  SCHEMA_ENDIANNESS,
  SCHEMA_FIELDS,
  SCHEMA_METADATA,
  SCHEMA_FEATURES,
};
enum FieldField : idx_t {
  FIELD_NAME,
  FIELD_NULLABLE,
  FIELD_TYPE_TYPE,
  FIELD_TYPE,
  FIELD_DICTIONARY,
  FIELD_CHILDREN,
  FIELD_METADATA,
};
enum BatchField : idx_t {
  BATCH_LENGTH,
  BATCH_NODES,
  BATCH_BUFFERS,
  BATCH_COMPRESSION,
  BATCH_VARIADIC,
};
enum FooterField : idx_t {
  FOOTER_VERSION,
  FOOTER_SCHEMA,
  FOOTER_DICTIONARIES,
  FOOTER_RECORD_BATCHES,
};

enum TypeId : uint8_t {
  TYPE_NONE,
  TYPE_NULL,
  TYPE_INT,
  TYPE_FLOAT,
  TYPE_BINARY,
  TYPE_UTF8,
  TYPE_BOOL,
  TYPE_DECIMAL,
  TYPE_DATE,
  TYPE_TIME,
  TYPE_TIMESTAMP,
  TYPE_INTERVAL,
  TYPE_LIST,
  TYPE_STRUCT,
  TYPE_UNION,
  TYPE_FIXED_BINARY,
  TYPE_FIXED_LIST,
  TYPE_MAP,
  TYPE_DURATION,
  TYPE_LARGE_BINARY,
  TYPE_LARGE_UTF8,
  TYPE_LARGE_LIST,
  TYPE_RUN_END,
  TYPE_BINARY_VIEW,
  TYPE_UTF8_VIEW,
  TYPE_LIST_VIEW,
  TYPE_LARGE_LIST_VIEW,
};

static constexpr idx_t SWAP_MONTH_DAY_NANO = 3;
static constexpr int64_t FEATURE_DICTIONARY_REPLACEMENT = 1;
static constexpr int64_t FEATURE_COMPRESSED_BODY = 2;
static constexpr idx_t MAX_DEPTH = 64;

char UnitChar(int16_t unit) {
  switch (unit) {
    case 0:
      return 's';
    case 1:
      return 'm';
    case 2:
      return 'u';
    case 3:
      return 'n';
    default:
      ThrowIpc("a time unit is invalid");
  }
}

int16_t UnitOf(char unit) {
  switch (unit) {
    case 's':
      return 0;
    case 'm':
      return 1;
    case 'u':
      return 2;
    case 'n':
      return 3;
    default:
      ThrowIpc("a time unit is invalid");
  }
}

std::string IntFormat(int32_t bit_width, bool is_signed) {
  switch (bit_width) {
    case 8:
      return is_signed ? "c" : "C";
    case 16:
      return is_signed ? "s" : "S";
    case 32:
      return is_signed ? "i" : "I";
    case 64:
      return is_signed ? "l" : "L";
    default:
      ThrowIpc(
        absl::StrCat("an integer of ", bit_width, " bits is not supported"),
        ERRCODE_FEATURE_NOT_SUPPORTED);
  }
}

std::string IntTableFormat(FlatBufferTable table) {
  return IntFormat(table.Scalar<int32_t>(0, 0),
                   table.Scalar<uint8_t>(1, 0) != 0);
}

//! The format of a Field's type, and the flags the type adds
std::string TypeFormat(uint8_t type_id, FlatBufferTable type, int64_t& flags) {
  switch (type_id) {
    case TYPE_NULL:
      return "n";
    case TYPE_INT:
      return IntTableFormat(type);
    case TYPE_FLOAT:
      switch (type.Scalar<int16_t>(0, 0)) {
        case 0:
          return "e";
        case 1:
          return "f";
        case 2:
          return "g";
        default:
          ThrowIpc("a floating point precision is invalid");
      }
    case TYPE_BINARY:
      return "z";
    case TYPE_UTF8:
      return "u";
    case TYPE_BOOL:
      return "b";
    case TYPE_DECIMAL: {
      const auto precision = type.Scalar<int32_t>(0, 0);
      const auto scale = type.Scalar<int32_t>(1, 0);
      const auto bit_width = type.Scalar<int32_t>(2, 128);
      if (bit_width != 32 && bit_width != 64 && bit_width != 128 &&
          bit_width != 256) {
        ThrowIpc(
          absl::StrCat("a decimal of ", bit_width, " bits is not supported"),
          ERRCODE_FEATURE_NOT_SUPPORTED);
      }
      if (bit_width == 128) {
        return absl::StrCat("d:", precision, ",", scale);
      }
      return absl::StrCat("d:", precision, ",", scale, ",", bit_width);
    }
    case TYPE_DATE:
      switch (type.Scalar<int16_t>(0, 1)) {
        case 0:
          return "tdD";
        case 1:
          return "tdm";
        default:
          ThrowIpc("a date unit is invalid");
      }
    case TYPE_TIME: {
      const auto unit = UnitChar(type.Scalar<int16_t>(0, 1));
      const auto bit_width = type.Scalar<int32_t>(1, 32);
      if (bit_width != ((unit == 's' || unit == 'm') ? 32 : 64)) {
        ThrowIpc("a time's bit width does not match its unit");
      }
      return std::string{'t', 't', unit};
    }
    case TYPE_TIMESTAMP: {
      const char unit = UnitChar(type.Scalar<int16_t>(0, 0));
      return absl::StrCat("ts", std::string_view(&unit, 1), ":",
                          type.String(1));
    }
    case TYPE_INTERVAL:
      switch (type.Scalar<int16_t>(0, 0)) {
        case 0:
          return "tiM";
        case 1:
          return "tiD";
        case 2:
          return "tin";
        default:
          ThrowIpc("an interval unit is invalid");
      }
    case TYPE_LIST:
      return "+l";
    case TYPE_STRUCT:
      return "+s";
    case TYPE_UNION: {
      const auto mode = type.Scalar<int16_t>(0, 0);
      if (mode != 0 && mode != 1) {
        ThrowIpc("a union mode is invalid");
      }
      auto ids = type.Vector(1, sizeof(int32_t));
      return absl::StrCat(mode == 0 ? "+us:" : "+ud:",
                          absl::StrJoin(std::views::iota(idx_t{0}, ids.Size()),
                                        ",", [&](std::string* out, idx_t i) {
                                          absl::StrAppend(
                                            out, ids.Scalar<int32_t>(i));
                                        }));
    }
    case TYPE_FIXED_BINARY:
      return absl::StrCat("w:", type.Scalar<int32_t>(0, 0));
    case TYPE_FIXED_LIST:
      return absl::StrCat("+w:", type.Scalar<int32_t>(0, 0));
    case TYPE_MAP:
      if (type.Scalar<uint8_t>(0, 0)) {
        flags |= ARROW_FLAG_MAP_KEYS_SORTED;
      }
      return "+m";
    case TYPE_DURATION:
      return std::string{'t', 'D', UnitChar(type.Scalar<int16_t>(0, 1))};
    case TYPE_LARGE_BINARY:
      return "Z";
    case TYPE_LARGE_UTF8:
      return "U";
    case TYPE_LARGE_LIST:
      return "+L";
    case TYPE_RUN_END:
      return "+r";
    case TYPE_BINARY_VIEW:
      return "vz";
    case TYPE_UTF8_VIEW:
      return "vu";
    case TYPE_LIST_VIEW:
      return "+vl";
    case TYPE_LARGE_LIST_VIEW:
      return "+vL";
    default:
      ThrowIpc(absl::StrCat("type ", type_id, " is not supported"),
               ERRCODE_FEATURE_NOT_SUPPORTED);
  }
}

std::string DecodeMetadata(FlatBufferTable table, idx_t field) {
  const auto entries = table.Vector(field, sizeof(uint32_t));
  std::vector<std::pair<std::string_view, std::string_view>> pairs;
  pairs.reserve(entries.Size());
  for (idx_t i = 0; i < entries.Size(); i++) {
    const auto entry = entries.Table(i);
    pairs.emplace_back(entry.String(0), entry.String(1));
  }
  return ArrowMetadataEncode(pairs);
}

void DecodeField(FlatBufferTable field, ArrowSchema& out,
                 std::vector<int64_t>& dictionary_ids, idx_t depth) {
  if (depth > MAX_DEPTH) {
    ThrowIpc("fields are nested too deeply");
  }
  int64_t flags =
    field.Scalar<uint8_t>(FIELD_NULLABLE, 0) ? ARROW_FLAG_NULLABLE : 0;
  int64_t type_flags = 0;
  const auto type_format =
    TypeFormat(field.Scalar<uint8_t>(FIELD_TYPE_TYPE, TYPE_NONE),
               field.Table(FIELD_TYPE), type_flags);
  auto children = field.Vector(FIELD_CHILDREN, sizeof(uint32_t));
  auto name = std::string(field.String(FIELD_NAME));
  auto metadata = DecodeMetadata(field, FIELD_METADATA);
  auto dictionary = field.Table(FIELD_DICTIONARY);
  ArrowSchema* value = &out;
  if (dictionary.Exists()) {
    auto index_type = dictionary.Table(1);
    const auto index_format =
      index_type.Exists() ? IntTableFormat(index_type) : "i";
    if (dictionary.Scalar<uint8_t>(2, 0)) {
      flags |= ARROW_FLAG_DICTIONARY_ORDERED;
    }
    ArrowSchemaInitOwned(out, index_format, std::move(name), 0, flags,
                         std::move(metadata));
    dictionary_ids.push_back(dictionary.Scalar<int64_t>(0, 0));
    value = &ArrowSchemaAddDictionary(out);
    ArrowSchemaInitOwned(*value, type_format, {}, children.Size(),
                         ARROW_FLAG_NULLABLE | type_flags);
  } else {
    ArrowSchemaInitOwned(out, type_format, std::move(name), children.Size(),
                         flags | type_flags, std::move(metadata));
  }
  for (idx_t i = 0; i < children.Size(); i++) {
    DecodeField(children.Table(i), *value->children[i], dictionary_ids,
                depth + 1);
  }
}

std::vector<ArrowIpcBlock> DecodeBlocks(FlatBufferVector blocks) {
  std::vector<ArrowIpcBlock> result(blocks.Size());
  if (!result.empty()) {
    memcpy(result.data(), blocks.Element(0),
           result.size() * sizeof(ArrowIpcBlock));
  }
  return result;
}

idx_t ParseNumber(const char*& format) {
  idx_t value = 0;
  bool digits = false;
  while (*format >= '0' && *format <= '9') {
    value = value * 10 + idx_t(*format - '0');
    digits = true;
    if (value > std::numeric_limits<int32_t>::max()) {
      ThrowIpc("a format number is too large");
    }
    format++;
  }
  if (!digits) {
    ThrowIpc("a format is missing a number");
  }
  return value;
}

//! Fills the layout of a field from its format
void LayoutOf(const char* format, ArrowIpcField& field) {
  field.format = format;
  const std::string_view text = field.format;
  const auto fixed = [&](idx_t width, idx_t swap) {
    field.layout = ArrowIpcLayout::FIXED;
    field.width = width;
    field.swap = swap;
    field.ipc_buffers = 2;
  };
  if (text.size() == 1) {
    switch (format[0]) {
      case 'n':
        field.layout = ArrowIpcLayout::NULL_TYPE;
        return;
      case 'b':
        field.layout = ArrowIpcLayout::BOOLEAN;
        field.ipc_buffers = 2;
        return;
      case 'c':
      case 'C':
        return fixed(1, 0);
      case 's':
      case 'S':
      case 'e':
        return fixed(2, 2);
      case 'i':
      case 'I':
      case 'f':
        return fixed(4, 4);
      case 'l':
      case 'L':
      case 'g':
        return fixed(8, 8);
      case 'z':
      case 'u':
        field.layout = ArrowIpcLayout::BINARY;
        field.ipc_buffers = 3;
        return;
      case 'Z':
      case 'U':
        field.layout = ArrowIpcLayout::LARGE_BINARY;
        field.ipc_buffers = 3;
        return;
      default:
        break;
    }
  } else if (text == "vz" || text == "vu") {
    field.layout = ArrowIpcLayout::VIEW;
    field.ipc_buffers = 2;
    return;
  } else if (text == "tdD" || text == "tts" || text == "ttm" || text == "tiM") {
    return fixed(4, 4);
  } else if (text == "tdm" || text == "ttu" || text == "ttn" ||
             (text.size() >= 3 && text[0] == 't' &&
              (text[1] == 's' || text[1] == 'D'))) {
    return fixed(8, 8);
  } else if (text == "tiD") {
    return fixed(8, 4);
  } else if (text == "tin") {
    return fixed(16, SWAP_MONTH_DAY_NANO);
  } else if (text.starts_with("d:")) {
    const char* cursor = format + 2;
    ParseNumber(cursor);
    if (*cursor++ != ',') {
      ThrowIpc("a decimal format is malformed");
    }
    ParseNumber(cursor);
    idx_t bits = 128;
    if (*cursor == ',') {
      cursor++;
      bits = ParseNumber(cursor);
    }
    if (*cursor || (bits != 32 && bits != 64 && bits != 128 && bits != 256)) {
      ThrowIpc("a decimal format is malformed");
    }
    return fixed(bits / 8, bits / 8);
  } else if (text.starts_with("w:")) {
    const char* cursor = format + 2;
    const auto width = ParseNumber(cursor);
    if (*cursor) {
      ThrowIpc("a fixed size binary format is malformed");
    }
    return fixed(width, 0);
  } else if (text == "+l" || text == "+m") {
    field.layout = ArrowIpcLayout::LIST;
    field.ipc_buffers = 2;
    return;
  } else if (text == "+L") {
    field.layout = ArrowIpcLayout::LARGE_LIST;
    field.ipc_buffers = 2;
    return;
  } else if (text == "+vl") {
    field.layout = ArrowIpcLayout::LIST_VIEW;
    field.ipc_buffers = 3;
    return;
  } else if (text == "+vL") {
    field.layout = ArrowIpcLayout::LARGE_LIST_VIEW;
    field.ipc_buffers = 3;
    return;
  } else if (text.starts_with("+w:")) {
    const char* cursor = format + 3;
    field.width = ParseNumber(cursor);
    if (*cursor) {
      ThrowIpc("a fixed size list format is malformed");
    }
    field.layout = ArrowIpcLayout::FIXED_LIST;
    field.ipc_buffers = 1;
    return;
  } else if (text == "+s") {
    field.layout = ArrowIpcLayout::STRUCT;
    field.ipc_buffers = 1;
    return;
  } else if (text == "+r") {
    field.layout = ArrowIpcLayout::RUN_END;
    return;
  } else if (text.starts_with("+us:") || text.starts_with("+ud:")) {
    const bool dense = text[2] == 'd';
    field.layout =
      dense ? ArrowIpcLayout::DENSE_UNION : ArrowIpcLayout::SPARSE_UNION;
    field.ipc_buffers = dense ? 2 : 1;
    const char* cursor = format + 4;
    while (*cursor) {
      const auto id = ParseNumber(cursor);
      if (id > 127) {
        ThrowIpc("a union type id is out of range");
      }
      field.union_type_ids.push_back(static_cast<int8_t>(id));
      if (*cursor == ',') {
        cursor++;
      } else if (*cursor) {
        ThrowIpc("a union format is malformed");
      }
    }
    return;
  }
  ThrowIpc(absl::StrCat("the format \"", text, "\" is not supported"),
           ERRCODE_FEATURE_NOT_SUPPORTED);
}

bool HasValidity(ArrowIpcLayout layout) {
  switch (layout) {
    case ArrowIpcLayout::NULL_TYPE:
    case ArrowIpcLayout::SPARSE_UNION:
    case ArrowIpcLayout::DENSE_UNION:
    case ArrowIpcLayout::RUN_END:
      return false;
    default:
      return true;
  }
}

}  // namespace

ArrowIpcMessage ArrowIpcMessage::Parse(const_data_ptr_t metadata, idx_t size) {
  auto message = FlatBufferTable::Root(metadata, size);
  ArrowIpcMessage result;
  result.version = message.Scalar<int16_t>(MESSAGE_VERSION, 0);
  if (result.version < ARROW_IPC_METADATA_V4 ||
      result.version > ARROW_IPC_METADATA_V5) {
    ThrowIpc(absl::StrCat("metadata version ", result.version + 1,
                          " is not supported, expected V4 or V5"),
             ERRCODE_FEATURE_NOT_SUPPORTED);
  }
  const auto type = message.Scalar<uint8_t>(MESSAGE_HEADER_TYPE, 0);
  if (type > uint8_t(ArrowIpcMessageType::SPARSE_TENSOR)) {
    ThrowIpc("a message type is invalid");
  }
  result.type = static_cast<ArrowIpcMessageType>(type);
  result.body_length = message.Scalar<int64_t>(MESSAGE_BODY_LENGTH, 0);
  if (result.body_length < 0) {
    ThrowIpc("a message body length is negative");
  }
  auto header = message.Table(MESSAGE_HEADER);
  if (!header.Exists() && result.type != ArrowIpcMessageType::NONE) {
    ThrowIpc("a message has no header");
  }
  switch (result.type) {
    case ArrowIpcMessageType::SCHEMA:
      result.schema = header;
      break;
    case ArrowIpcMessageType::DICTIONARY_BATCH:
      result.dictionary_id = header.Scalar<int64_t>(0, 0);
      result.is_delta = header.Scalar<uint8_t>(2, 0) != 0;
      header = header.Table(1);
      if (!header.Exists()) {
        ThrowIpc("a dictionary batch has no data");
      }
      [[fallthrough]];
    case ArrowIpcMessageType::RECORD_BATCH: {
      result.length = header.Scalar<int64_t>(BATCH_LENGTH, 0);
      if (result.length < 0) {
        ThrowIpc("a record batch length is negative");
      }
      result.nodes = header.Vector(BATCH_NODES, sizeof(ArrowIpcFieldNode));
      result.buffers = header.Vector(BATCH_BUFFERS, sizeof(ArrowIpcBufferSpan));
      result.variadic_counts = header.Vector(BATCH_VARIADIC, sizeof(int64_t));
      auto compression = header.Table(BATCH_COMPRESSION);
      if (compression.Exists()) {
        if (compression.Scalar<int8_t>(1, 0) != 0) {
          ThrowIpc("only buffer by buffer body compression is supported",
                   ERRCODE_FEATURE_NOT_SUPPORTED);
        }
        switch (compression.Scalar<int8_t>(0, 0)) {
          case 0:
            result.codec = ArrowIpcCodec::LZ4_FRAME;
            break;
          case 1:
            result.codec = ArrowIpcCodec::ZSTD;
            break;
          default:
            ThrowIpc("a compression codec is invalid");
        }
      }
      break;
    }
    default:
      break;
  }
  return result;
}

ArrowIpcSchema ArrowIpcDecodeSchema(FlatBufferTable schema) {
  ArrowIpcSchema result;
  const auto endianness = schema.Scalar<int16_t>(SCHEMA_ENDIANNESS, 0);
  if (endianness != 0 && endianness != 1) {
    ThrowIpc("a schema's endianness is invalid");
  }
  result.big_endian = endianness == 1;
  auto features = schema.Vector(SCHEMA_FEATURES, sizeof(int64_t));
  for (idx_t i = 0; i < features.Size(); i++) {
    if (features.Scalar<int64_t>(i) == FEATURE_DICTIONARY_REPLACEMENT) {
      result.dictionary_replacement = true;
    }
  }
  auto fields = schema.Vector(SCHEMA_FIELDS, sizeof(uint32_t));
  auto& root = result.schema.arrow_schema;
  ArrowSchemaInitOwned(root, "+s", {}, fields.Size(), 0,
                       DecodeMetadata(schema, SCHEMA_METADATA));
  for (idx_t i = 0; i < fields.Size(); i++) {
    DecodeField(fields.Table(i), *root.children[i], result.dictionary_ids, 1);
  }
  return result;
}

static ArrowIpcSchema DecodeFooterSchema(const FlatBufferTable& footer) {
  auto schema = footer.Table(FOOTER_SCHEMA);
  if (!schema.Exists()) {
    ThrowIpc("the footer has no schema");
  }
  return ArrowIpcDecodeSchema(schema);
}

ArrowIpcSchema ArrowIpcDecodeFooterSchema(const_data_ptr_t data, idx_t size) {
  return DecodeFooterSchema(FlatBufferTable::Root(data, size));
}

ArrowIpcFooter ArrowIpcDecodeFooter(const_data_ptr_t data, idx_t size) {
  auto footer = FlatBufferTable::Root(data, size);
  ArrowIpcFooter result;
  result.version = footer.Scalar<int16_t>(FOOTER_VERSION, 0);
  result.schema = DecodeFooterSchema(footer);
  result.dictionaries =
    DecodeBlocks(footer.Vector(FOOTER_DICTIONARIES, sizeof(ArrowIpcBlock)));
  result.record_batches =
    DecodeBlocks(footer.Vector(FOOTER_RECORD_BATCHES, sizeof(ArrowIpcBlock)));
  return result;
}

ArrowIpcFieldTree::ArrowIpcFieldTree(const ArrowSchema& schema,
                                     std::span<const int64_t> dictionary_ids) {
  idx_t next_dictionary = 0;
  roots.push_back(DConstants::INVALID_INDEX);
  roots[0] = Add(schema, dictionary_ids, next_dictionary);
  if (fields[roots[0]].layout != ArrowIpcLayout::STRUCT) {
    ThrowIpc("a record batch schema must be a struct");
  }
}

idx_t ArrowIpcFieldTree::DictionaryTree(int64_t id) const {
  auto entry = dictionary_trees.find(id);
  return entry == dictionary_trees.end() ? DConstants::INVALID_INDEX
                                         : entry->second;
}

idx_t ArrowIpcFieldTree::Add(const ArrowSchema& schema,
                             std::span<const int64_t> dictionary_ids,
                             idx_t& next_dictionary) {
  const auto index = fields.size();
  fields.emplace_back();
  LayoutOf(schema.format, fields[index]);
  if (schema.dictionary) {
    const auto layout = fields[index].layout;
    if (layout != ArrowIpcLayout::FIXED || fields[index].format.size() != 1) {
      ThrowIpc("a dictionary's index type must be an integer");
    }
    if (next_dictionary >= dictionary_ids.size()) {
      ThrowIpc("a dictionary encoded field has no dictionary id");
    }
    const auto id = dictionary_ids[next_dictionary++];
    fields[index].dictionary_id = id;
    const auto tree = roots.size();
    roots.push_back(DConstants::INVALID_INDEX);
    dictionary_trees[id] = tree;
    const auto value_root =
      Add(*schema.dictionary, dictionary_ids, next_dictionary);
    roots[tree] = value_root;
    fields[index].dictionary_tree = tree;
  }
  idx_t nodes = 1;
  idx_t buffers = fields[index].ipc_buffers;
  idx_t views = fields[index].layout == ArrowIpcLayout::VIEW ? 1 : 0;
  std::vector<idx_t> children;
  for (int64_t i = 0; i < schema.n_children; i++) {
    const auto child =
      Add(*schema.children[i], dictionary_ids, next_dictionary);
    children.push_back(child);
    nodes += fields[child].subtree_nodes;
    buffers += fields[child].subtree_buffers;
    views += fields[child].subtree_views;
  }
  auto& field = fields[index];
  field.children = std::move(children);
  field.subtree_nodes = nodes;
  field.subtree_buffers = buffers;
  field.subtree_views = views;
  const auto expected_children = [&](idx_t count) {
    if (field.children.size() != count) {
      ThrowIpc(absl::StrCat("a field of format \"", field.format,
                            "\" must have ", count, " children"));
    }
  };
  switch (field.layout) {
    case ArrowIpcLayout::LIST:
    case ArrowIpcLayout::LARGE_LIST:
    case ArrowIpcLayout::LIST_VIEW:
    case ArrowIpcLayout::LARGE_LIST_VIEW:
    case ArrowIpcLayout::FIXED_LIST:
      expected_children(1);
      break;
    case ArrowIpcLayout::RUN_END:
      expected_children(2);
      break;
    case ArrowIpcLayout::SPARSE_UNION:
    case ArrowIpcLayout::DENSE_UNION:
      if (field.union_type_ids.empty()) {
        for (idx_t i = 0; i < field.children.size() && i < 128; i++) {
          field.union_type_ids.push_back(static_cast<int8_t>(i));
        }
      }
      expected_children(field.union_type_ids.size());
      break;
    case ArrowIpcLayout::STRUCT:
      break;
    default:
      expected_children(0);
      break;
  }
  return index;
}

//===--------------------------------------------------------------------===//
// Decoding
//===--------------------------------------------------------------------===//

struct ArrowIpcDictionaries {
  absl::Mutex lock;
  irs::containers::FlatHashMap<int64_t, std::shared_ptr<ArrowArrayWrapper>>
    arrays ABSL_GUARDED_BY(lock);
};

struct ArrowIpcDecoder::State {
  const ArrowIpcMessage& message;
  const ArrowIpcBody& body;
  idx_t node = 0;
  idx_t buffer = 0;
  idx_t variadic = 0;
  idx_t depth = 0;
};

namespace {

struct DecodedArrayData {
  std::shared_ptr<void> body;
  std::vector<AllocatedData> owned;
  std::vector<const void*> buffers;
  std::vector<idx_t> sizes;
  std::vector<int64_t> variadic_sizes;
  std::vector<ArrowArray*> children;
  ArrowArray* dictionary = nullptr;
};

void ReleaseDecodedArray(ArrowArray* array) {
  if (!array || !array->release) {
    return;
  }
  auto data = static_cast<DecodedArrayData*>(array->private_data);
  for (auto child : data->children) {
    if (child->release) {
      child->release(child);
    }
    delete child;
  }
  if (data->dictionary) {
    if (data->dictionary->release) {
      data->dictionary->release(data->dictionary);
    }
    delete data->dictionary;
  }
  delete data;
  array->release = nullptr;
}

void ReleaseSharedDictionary(ArrowArray* array) {
  if (!array || !array->release) {
    return;
  }
  delete static_cast<std::shared_ptr<ArrowArrayWrapper>*>(array->private_data);
  array->release = nullptr;
}

//! An array over a shared dictionary's buffers and children that keeps the
//! dictionary alive
ArrowArray* ShareDictionary(
  const std::shared_ptr<ArrowArrayWrapper>& dictionary) {
  auto result = new ArrowArray(dictionary->arrow_array);
  result->private_data = new std::shared_ptr<ArrowArrayWrapper>(dictionary);
  result->release = ReleaseSharedDictionary;
  return result;
}

void SwapBytes(data_ptr_t data, idx_t size, idx_t word) {
  for (idx_t at = 0; at + word <= size; at += word) {
    std::reverse(data + at, data + at + word);
  }
}

int64_t CheckedProduct(int64_t a, int64_t b) {
  int64_t result;
  if (a < 0 || b < 0 || __builtin_mul_overflow(a, b, &result)) {
    ThrowIpc("a buffer size overflows");
  }
  return result;
}

idx_t BitmapBytes(int64_t length) {
  return static_cast<idx_t>((length + 7) / 8);
}

template<typename T>
T LoadValue(const void* data, idx_t index) {
  T value;
  memcpy(&value, static_cast<const_data_ptr_t>(data) + index * sizeof(T),
         sizeof(T));
  return value;
}

int OffsetWidth(ArrowIpcLayout layout) {
  return layout == ArrowIpcLayout::LARGE_BINARY ||
             layout == ArrowIpcLayout::LARGE_LIST ||
             layout == ArrowIpcLayout::LARGE_LIST_VIEW
           ? 8
           : 4;
}

int64_t LoadOffset(const void* data, idx_t index, int width) {
  return width == 8 ? LoadValue<int64_t>(data, index)
                    : LoadValue<int32_t>(data, index);
}

std::shared_ptr<ArrowArrayWrapper> AppendDictionary(const ArrowIpcField& field,
                                                    const ArrowArray& head,
                                                    const ArrowArray& tail,
                                                    Allocator& allocator) {
  auto result = std::make_shared<ArrowArrayWrapper>();
  auto& out = result->arrow_array;
  auto data = new DecodedArrayData();
  out.private_data = data;
  out.release = ReleaseDecodedArray;
  out.length = head.length + tail.length;
  out.null_count = head.null_count + tail.null_count;
  out.offset = 0;
  out.n_children = 0;
  out.children = nullptr;
  out.dictionary = nullptr;
  const std::array<const DecodedArrayData*, 2> parts{
    static_cast<const DecodedArrayData*>(head.private_data),
    static_cast<const DecodedArrayData*>(tail.private_data)};
  const std::array<idx_t, 2> lengths{static_cast<idx_t>(head.length),
                                     static_cast<idx_t>(tail.length)};
  const auto add = [&](idx_t size) {
    auto buffer = allocator.Allocate(std::max<idx_t>(size, 1));
    const auto pointer = buffer.get();
    data->owned.push_back(std::move(buffer));
    data->buffers.push_back(pointer);
    data->sizes.push_back(size);
    return pointer;
  };
  const auto bits = [&](idx_t buffer) {
    if (!parts[0]->buffers[buffer] && !parts[1]->buffers[buffer]) {
      data->buffers.push_back(nullptr);
      data->sizes.push_back(0);
      return;
    }
    const auto size = BitmapBytes(out.length);
    const auto to = add(size);
    memset(to, 0, size);
    idx_t at = 0;
    for (idx_t part = 0; part < 2; part++) {
      const auto from =
        static_cast<const_data_ptr_t>(parts[part]->buffers[buffer]);
      for (idx_t i = 0; i < lengths[part]; i++, at++) {
        if (!from || (from[i / 8] >> (i % 8)) & 1) {
          to[at / 8] |= static_cast<data_t>(1 << (at % 8));
        }
      }
    }
  };
  idx_t buffer = 0;
  if (HasValidity(field.layout)) {
    bits(buffer++);
  }
  switch (field.layout) {
    case ArrowIpcLayout::NULL_TYPE:
      break;
    case ArrowIpcLayout::BOOLEAN:
      bits(buffer);
      break;
    case ArrowIpcLayout::FIXED: {
      const auto to = add((lengths[0] + lengths[1]) * field.width);
      for (idx_t part = 0, at = 0; part < 2;
           at += lengths[part] * field.width, part++) {
        if (lengths[part] != 0) {
          memcpy(to + at, parts[part]->buffers[buffer],
                 lengths[part] * field.width);
        }
      }
      break;
    }
    case ArrowIpcLayout::BINARY:
    case ArrowIpcLayout::LARGE_BINARY: {
      const auto width = OffsetWidth(field.layout);
      std::array<int64_t, 2> starts{};
      std::array<int64_t, 2> ends{};
      for (idx_t part = 0; part < 2; part++) {
        if (lengths[part] != 0) {
          starts[part] = LoadOffset(parts[part]->buffers[buffer], 0, width);
          ends[part] =
            LoadOffset(parts[part]->buffers[buffer], lengths[part], width);
        }
      }
      const auto offsets =
        add((lengths[0] + lengths[1] + 1) * static_cast<idx_t>(width));
      const auto values =
        add(static_cast<idx_t>(ends[0] - starts[0] + ends[1] - starts[1]));
      idx_t at = 0;
      int64_t base = 0;
      const auto store = [&](int64_t offset) {
        if (width == 8) {
          memcpy(offsets + at * 8, &offset, 8);
        } else {
          const auto narrow = static_cast<int32_t>(offset);
          memcpy(offsets + at * 4, &narrow, 4);
        }
        at++;
      };
      for (idx_t part = 0; part < 2; part++) {
        for (idx_t i = 0; i < lengths[part]; i++) {
          store(base + LoadOffset(parts[part]->buffers[buffer], i, width) -
                starts[part]);
        }
        if (ends[part] != starts[part]) {
          memcpy(
            values + base,
            static_cast<const_data_ptr_t>(parts[part]->buffers[buffer + 1]) +
              starts[part],
            static_cast<idx_t>(ends[part] - starts[part]));
        }
        base += ends[part] - starts[part];
      }
      store(base);
      break;
    }
    default:
      ThrowIpc("a delta dictionary batch of this type is not supported",
               ERRCODE_FEATURE_NOT_SUPPORTED);
  }
  out.n_buffers = static_cast<int64_t>(data->buffers.size());
  out.buffers = data->buffers.data();
  return result;
}

ArrowIpcFieldNode CheckedNode(const ArrowIpcMessage& message, idx_t index) {
  if (index >= message.NodeCount()) {
    ThrowIpc("a record batch has fewer nodes than its schema has fields");
  }
  const auto node = message.Node(index);
  if (node.length < 0 || node.null_count < 0 || node.null_count > node.length) {
    ThrowIpc("a field node's length or null count is invalid");
  }
  return node;
}

ArrowIpcBufferSpan CheckedSpan(const ArrowIpcMessage& message, idx_t index,
                               idx_t body_size) {
  const auto span = message.Buffer(index);
  if (span.offset < 0 || span.length < 0 ||
      static_cast<idx_t>(span.offset) > body_size ||
      static_cast<idx_t>(span.length) >
        body_size - static_cast<idx_t>(span.offset)) {
    ThrowIpc("a buffer is outside of its message body");
  }
  return span;
}

int64_t UncompressedLength(const ArrowIpcMessage& message,
                           const_data_ptr_t data, idx_t size) {
  int64_t length;
  if (size < sizeof(length)) {
    ThrowIpc("a compressed buffer has no length prefix");
  }
  memcpy(&length, data, sizeof(length));
  if (length < -1) {
    ThrowIpc("a buffer's uncompressed length is invalid");
  }
  if (length > 0 && static_cast<idx_t>(length) >
                      MaxUncompressedLength(ArrowIpcBlockCodec(message.codec),
                                            size - sizeof(length))) {
    ThrowIpc("a buffer's uncompressed length is too large");
  }
  return length;
}

idx_t VariadicCount(const ArrowIpcMessage& message, idx_t& variadic) {
  if (variadic >= message.variadic_counts.Size()) {
    ThrowIpc(
      "a record batch lists fewer variadic buffer counts than its view fields");
  }
  const auto count = message.variadic_counts.Scalar<int64_t>(variadic++);
  if (count < 0 || static_cast<idx_t>(count) > message.BufferCount()) {
    ThrowIpc("a variadic buffer count is invalid");
  }
  return static_cast<idx_t>(count);
}

}  // namespace

ArrowIpcDecoder::ArrowIpcDecoder(const ArrowIpcSchema& schema,
                                 Allocator& allocator)
  : tree(schema.schema.arrow_schema, schema.dictionary_ids),
    allocator(allocator),
    big_endian(schema.big_endian),
    dictionaries(std::make_shared<ArrowIpcDictionaries>()),
    decompressor(std::make_unique<BlockDecompressor>()) {
  if (schema.dictionary_replacement) {
    ThrowIpc("the stream uses the unsupported feature DICTIONARY_REPLACEMENT",
             ERRCODE_FEATURE_NOT_SUPPORTED);
  }
}

ArrowIpcDecoder::~ArrowIpcDecoder() = default;

void ArrowIpcDecoder::SkipField(idx_t field, State& state) const {
  auto& entry = tree.Field(field);
  state.node += entry.subtree_nodes;
  state.buffer += entry.subtree_buffers;
  for (idx_t i = 0; i < entry.subtree_views; i++) {
    state.buffer += VariadicCount(state.message, state.variadic);
  }
}

void ArrowIpcDecoder::Decode(const ArrowIpcMessage& message,
                             const ArrowIpcBody& body, idx_t field_index,
                             State& state, ArrowArray& out) {
  const auto& field = tree.Field(field_index);
  if (state.depth++ > MAX_DEPTH) {
    ThrowIpc("arrays are nested too deeply");
  }
  const auto node = CheckedNode(message, state.node++);
  auto data = new DecodedArrayData();
  out.private_data = data;
  out.release = ReleaseDecodedArray;
  out.length = node.length;
  out.null_count = node.null_count;
  out.offset = 0;
  out.n_children = 0;
  out.children = nullptr;
  out.dictionary = nullptr;
  data->body = body.owner;

  const auto writable = [&](const_data_ptr_t pointer, idx_t size) {
    for (auto& owned : data->owned) {
      if (owned.get() == pointer) {
        return owned.get();
      }
    }
    auto copy = allocator.Allocate(size);
    memcpy(copy.get(), pointer, size);
    const auto result = copy.get();
    data->owned.push_back(std::move(copy));
    return result;
  };

  const auto read_buffer = [&](idx_t swap) {
    if (state.buffer >= message.BufferCount()) {
      ThrowIpc("a record batch has fewer buffers than its schema needs");
    }
    const auto span = CheckedSpan(message, state.buffer++, body.size);
    const_data_ptr_t pointer = body.data + span.offset;
    idx_t size = static_cast<idx_t>(span.length);
    if (message.codec != ArrowIpcCodec::NONE && size > 0) {
      const auto uncompressed = UncompressedLength(message, pointer, size);
      pointer += sizeof(int64_t);
      size -= sizeof(int64_t);
      if (uncompressed >= 0) {
        auto target = allocator.Allocate(
          std::max<idx_t>(static_cast<idx_t>(uncompressed), 1));
        std::string error;
        if (!decompressor->TryDecompress(
              ArrowIpcBlockCodec(message.codec), pointer, size, target.get(),
              static_cast<idx_t>(uncompressed), error)) {
          ThrowIpc(absl::StrCat("failed to decompress a buffer with ",
                                ArrowIpcCodecName(message.codec), ": ", error));
        }
        pointer = target.get();
        size = static_cast<idx_t>(uncompressed);
        data->owned.push_back(std::move(target));
      }
    }
    if (big_endian && swap > 1 && size > 0) {
      const auto swapped = writable(pointer, size);
      if (swap == SWAP_MONTH_DAY_NANO) {
        for (idx_t at = 0; at + 16 <= size; at += 16) {
          SwapBytes(swapped + at, 8, 4);
          SwapBytes(swapped + at + 8, 8, 8);
        }
      } else {
        SwapBytes(swapped, size, swap);
      }
      pointer = swapped;
    }
    data->buffers.push_back(pointer);
    data->sizes.push_back(size);
  };

  const auto length = node.length;
  if (HasValidity(field.layout)) {
    read_buffer(0);
    if (node.null_count == 0) {
      data->buffers.back() = nullptr;
    } else if (data->sizes.back() == 0) {
      ThrowIpc("a field with nulls has no validity bitmap");
    } else if (data->sizes.back() < BitmapBytes(length)) {
      ThrowIpc("a validity bitmap is smaller than its field");
    }
  }
  const auto offset_width = OffsetWidth(field.layout);
  const auto offset_at = [&](idx_t buffer, idx_t i) {
    return LoadOffset(data->buffers[buffer], i, offset_width);
  };
  //! Checks offsets [first, last] of a buffer of length + 1 offsets against the
  //! range they index
  const auto check_offsets = [&](idx_t buffer, int64_t limit) {
    if (length == 0) {
      return;
    }
    if (data->sizes[buffer] <
        static_cast<idx_t>(CheckedProduct(length + 1, offset_width))) {
      ThrowIpc("an offsets buffer is smaller than its field");
    }
    const auto first = offset_at(buffer, 0);
    const auto last = offset_at(buffer, static_cast<idx_t>(length));
    if (first < 0 || first > last || last > limit) {
      ThrowIpc("offsets point outside of their data");
    }
  };

  const auto& child_fields = field.children;
  switch (field.layout) {
    case ArrowIpcLayout::NULL_TYPE:
      break;
    case ArrowIpcLayout::BOOLEAN:
      read_buffer(0);
      if (data->sizes.back() < BitmapBytes(length)) {
        ThrowIpc("a boolean buffer is smaller than its field");
      }
      break;
    case ArrowIpcLayout::FIXED:
      read_buffer(field.swap);
      if (data->sizes.back() < static_cast<idx_t>(CheckedProduct(
                                 length, NumericCast<int64_t>(field.width)))) {
        ThrowIpc("a values buffer is smaller than its field");
      }
      break;
    case ArrowIpcLayout::BINARY:
    case ArrowIpcLayout::LARGE_BINARY:
      read_buffer(offset_width);
      read_buffer(0);
      check_offsets(1, NumericCast<int64_t>(data->sizes[2]));
      break;
    case ArrowIpcLayout::VIEW: {
      read_buffer(0);
      if (data->sizes.back() < static_cast<idx_t>(CheckedProduct(length, 16))) {
        ThrowIpc("a views buffer is smaller than its field");
      }
      const auto count = VariadicCount(message, state.variadic);
      for (idx_t i = 0; i < count; i++) {
        read_buffer(0);
        data->variadic_sizes.push_back(
          NumericCast<int64_t>(data->sizes.back()));
      }
      if (big_endian && length > 0) {
        const auto views = writable(
          static_cast<const_data_ptr_t>(data->buffers[1]), data->sizes[1]);
        for (idx_t i = 0; i < static_cast<idx_t>(length); i++) {
          auto view = views + i * 16;
          SwapBytes(view, 4, 4);
          int32_t size;
          memcpy(&size, view, sizeof(size));
          if (size > 12) {
            SwapBytes(view + 8, 8, 4);
          }
        }
        data->buffers[1] = views;
      }
      break;
    }
    case ArrowIpcLayout::LIST:
    case ArrowIpcLayout::LARGE_LIST:
      read_buffer(offset_width);
      break;
    case ArrowIpcLayout::LIST_VIEW:
    case ArrowIpcLayout::LARGE_LIST_VIEW:
      read_buffer(offset_width);
      read_buffer(offset_width);
      for (idx_t b = 1; b <= 2; b++) {
        if (data->sizes[b] <
            static_cast<idx_t>(CheckedProduct(length, offset_width))) {
          ThrowIpc("a list view buffer is smaller than its field");
        }
      }
      break;
    case ArrowIpcLayout::SPARSE_UNION:
    case ArrowIpcLayout::DENSE_UNION:
      if (message.version < ARROW_IPC_METADATA_V5) {
        ThrowIpc("unions are only supported with metadata version V5",
                 ERRCODE_FEATURE_NOT_SUPPORTED);
      }
      read_buffer(0);
      if (data->sizes.back() < static_cast<idx_t>(length)) {
        ThrowIpc("a union's type ids buffer is smaller than its field");
      }
      if (field.layout == ArrowIpcLayout::DENSE_UNION) {
        read_buffer(4);
        if (data->sizes.back() <
            static_cast<idx_t>(CheckedProduct(length, 4))) {
          ThrowIpc("a union's offsets buffer is smaller than its field");
        }
      }
      break;
    default:
      break;
  }

  if (field.layout == ArrowIpcLayout::VIEW) {
    data->buffers.push_back(data->variadic_sizes.data());
  }
  out.n_buffers = NumericCast<int64_t>(data->buffers.size());
  out.buffers = data->buffers.empty() ? nullptr : data->buffers.data();

  data->children.reserve(child_fields.size());
  for (idx_t i = 0; i < child_fields.size(); i++) {
    auto child = new ArrowArray();
    child->release = nullptr;
    data->children.push_back(child);
    out.n_children = NumericCast<int64_t>(data->children.size());
    out.children = data->children.data();
    Decode(message, body, child_fields[i], state, *child);
  }

  const auto child_length = [&](idx_t i) { return data->children[i]->length; };
  switch (field.layout) {
    case ArrowIpcLayout::LIST:
    case ArrowIpcLayout::LARGE_LIST:
      check_offsets(1, child_length(0));
      break;
    case ArrowIpcLayout::LIST_VIEW:
    case ArrowIpcLayout::LARGE_LIST_VIEW:
      break;
    case ArrowIpcLayout::FIXED_LIST:
      if (child_length(0) <
          CheckedProduct(length, NumericCast<int64_t>(field.width))) {
        ThrowIpc("a fixed size list's child is shorter than its lists");
      }
      break;
    case ArrowIpcLayout::STRUCT:
      for (idx_t i = 0; i < data->children.size(); i++) {
        if (child_length(i) < length) {
          ThrowIpc("a struct's child is shorter than the struct");
        }
      }
      break;
    case ArrowIpcLayout::SPARSE_UNION:
    case ArrowIpcLayout::DENSE_UNION: {
      const bool dense = field.layout == ArrowIpcLayout::DENSE_UNION;
      if (!dense) {
        for (idx_t i = 0; i < data->children.size(); i++) {
          if (child_length(i) < length) {
            ThrowIpc("a sparse union's child is shorter than the union");
          }
        }
      }
      break;
    }
    case ArrowIpcLayout::RUN_END: {
      const auto runs = child_length(0);
      if (length > 0 && runs == 0) {
        ThrowIpc("a run end encoded field has no runs");
      }
      if (child_length(1) < runs) {
        ThrowIpc("a run end encoded field has fewer values than runs");
      }
      break;
    }
    default:
      break;
  }

  if (field.dictionary_id >= 0) {
    std::shared_ptr<ArrowArrayWrapper> dictionary;
    {
      const absl::MutexLock guard(dictionaries->lock);
      auto entry = dictionaries->arrays.find(field.dictionary_id);
      if (entry != dictionaries->arrays.end()) {
        dictionary = entry->second;
      }
    }
    if (!dictionary) {
      ThrowIpc(absl::StrCat("a record batch uses dictionary ",
                            field.dictionary_id,
                            " before its dictionary batch"));
    }
    data->dictionary = ShareDictionary(dictionary);
    out.dictionary = data->dictionary;
  }
  state.depth--;
}

void ArrowIpcDecoder::ValidateField(idx_t field_index, const ArrowArray& array,
                                    int64_t offset, int64_t length,
                                    idx_t depth) const {
  const auto& field = tree.Field(field_index);
  if (depth > MAX_DEPTH) {
    ThrowIpc("arrays are nested too deeply");
  }
  if (length == 0 && field.layout != ArrowIpcLayout::RUN_END) {
    return;
  }
  const auto& data = *static_cast<const DecodedArrayData*>(array.private_data);
  const auto begin = static_cast<idx_t>(offset);
  const auto end = begin + static_cast<idx_t>(length);
  const idx_t first_buffer = HasValidity(field.layout) ? 1 : 0;
  const auto offset_width = OffsetWidth(field.layout);
  const auto wide = offset_width == 8;
  const auto offset_at = [&](idx_t buffer, idx_t i) {
    return LoadOffset(array.buffers[buffer], i, offset_width);
  };
  //! Offsets [begin, end] must increase and stay inside [0, limit]
  const auto check_offsets = [&](int64_t limit) {
    const auto increasing = [&](auto typed) {
      using T = decltype(typed);
      auto previous =
        static_cast<int64_t>(LoadValue<T>(array.buffers[first_buffer], begin));
      if (previous < 0) {
        ThrowIpc("offsets point outside of their data");
      }
      for (idx_t i = begin + 1; i <= end; i++) {
        const auto value =
          static_cast<int64_t>(LoadValue<T>(array.buffers[first_buffer], i));
        if (value < previous) {
          ThrowIpc("offsets are not increasing");
        }
        previous = value;
      }
      return previous;
    };
    if ((wide ? increasing(int64_t()) : increasing(int32_t())) > limit) {
      ThrowIpc("offsets point outside of their data");
    }
  };
  const auto child = [&](idx_t i) -> const ArrowArray& {
    return *array.children[i];
  };
  switch (field.layout) {
    case ArrowIpcLayout::BINARY:
    case ArrowIpcLayout::LARGE_BINARY:
      check_offsets(NumericCast<int64_t>(data.sizes[2]));
      break;
    case ArrowIpcLayout::VIEW: {
      const auto count = NumericCast<int64_t>(data.variadic_sizes.size());
      for (idx_t i = begin; i < end; i++) {
        const auto view =
          static_cast<const_data_ptr_t>(array.buffers[1]) + i * 16;
        const auto size = LoadValue<int32_t>(view, 0);
        if (size < 0) {
          ThrowIpc("a view has a negative length");
        }
        if (size > 12) {
          const auto buffer = LoadValue<int32_t>(view + 8, 0);
          const auto at = LoadValue<int32_t>(view + 12, 0);
          if (buffer < 0 || buffer >= count || at < 0 ||
              int64_t(at) + size >
                data.variadic_sizes[static_cast<idx_t>(buffer)]) {
            ThrowIpc("a view points outside of its data buffers");
          }
        }
      }
      break;
    }
    case ArrowIpcLayout::LIST:
    case ArrowIpcLayout::LARGE_LIST: {
      check_offsets(child(0).length);
      const auto first = offset_at(first_buffer, begin);
      const auto last = offset_at(first_buffer, end);
      ValidateField(field.children[0], child(0), child(0).offset + first,
                    last - first, depth + 1);
      break;
    }
    case ArrowIpcLayout::LIST_VIEW:
    case ArrowIpcLayout::LARGE_LIST_VIEW: {
      const auto in_child = [&](auto typed) {
        using T = decltype(typed);
        const auto limit = child(0).length;
        for (idx_t i = begin; i < end; i++) {
          const auto at =
            static_cast<int64_t>(LoadValue<T>(array.buffers[1], i));
          const auto size =
            static_cast<int64_t>(LoadValue<T>(array.buffers[2], i));
          if (at < 0 || size < 0 || at > limit || size > limit - at) {
            ThrowIpc("a list view points outside of its child");
          }
        }
      };
      if (wide) {
        in_child(int64_t());
      } else {
        in_child(int32_t());
      }
      ValidateField(field.children[0], child(0), child(0).offset,
                    child(0).length, depth + 1);
      break;
    }
    case ArrowIpcLayout::FIXED_LIST: {
      const auto size = NumericCast<int64_t>(field.width);
      ValidateField(field.children[0], child(0),
                    child(0).offset + offset * size, length * size, depth + 1);
      break;
    }
    case ArrowIpcLayout::STRUCT:
      for (idx_t i = 0; i < field.children.size(); i++) {
        ValidateField(field.children[i], child(i), child(i).offset + offset,
                      length, depth + 1);
      }
      break;
    case ArrowIpcLayout::SPARSE_UNION:
    case ArrowIpcLayout::DENSE_UNION: {
      const bool dense = field.layout == ArrowIpcLayout::DENSE_UNION;
      int8_t child_of[128];
      memset(child_of, -1, sizeof(child_of));
      for (idx_t i = 0; i < field.union_type_ids.size(); i++) {
        child_of[field.union_type_ids[i]] = static_cast<int8_t>(i);
      }
      for (idx_t i = begin; i < end; i++) {
        const auto id = LoadValue<int8_t>(array.buffers[0], i);
        if (id < 0 || child_of[id] < 0) {
          ThrowIpc("a union type id is not among the union's");
        }
        if (dense) {
          const auto at = LoadValue<int32_t>(array.buffers[1], i);
          if (at < 0 || at >= child(static_cast<idx_t>(child_of[id])).length) {
            ThrowIpc("a dense union offset points outside of its child");
          }
        }
      }
      for (idx_t i = 0; i < field.children.size(); i++) {
        if (dense) {
          ValidateField(field.children[i], child(i), child(i).offset,
                        child(i).length, depth + 1);
        } else {
          ValidateField(field.children[i], child(i), child(i).offset + offset,
                        length, depth + 1);
        }
      }
      break;
    }
    case ArrowIpcLayout::RUN_END: {
      const auto& run_ends = child(0);
      const auto& run_field = tree.Field(field.children[0]);
      if (run_field.layout != ArrowIpcLayout::FIXED || run_ends.n_buffers < 2) {
        ThrowIpc("run ends must be integers");
      }
      const auto last_run_end = [&](auto typed) {
        using T = decltype(typed);
        int64_t previous = 0;
        for (idx_t i = 0; i < static_cast<idx_t>(run_ends.length); i++) {
          const auto value = static_cast<int64_t>(LoadValue<T>(
            run_ends.buffers[1], static_cast<idx_t>(run_ends.offset) + i));
          if (value <= previous) {
            ThrowIpc("run ends are not increasing");
          }
          previous = value;
        }
        return previous;
      };
      const auto previous = [&]() -> int64_t {
        switch (run_field.width) {
          case 2:
            return last_run_end(int16_t());
          case 4:
            return last_run_end(int32_t());
          case 8:
            return last_run_end(int64_t());
          default:
            if (run_ends.length > 0) {
              ThrowIpc("run ends must be 16, 32 or 64 bit integers");
            }
            return 0;
        }
      }();
      if (previous < offset + length) {
        ThrowIpc("the last run end is before the field's end");
      }
      ValidateField(field.children[1], child(1), child(1).offset,
                    child(1).length, depth + 1);
      break;
    }
    default:
      break;
  }
  if (field.dictionary_id >= 0 && array.dictionary) {
    const auto limit = array.dictionary->length;
    const auto validity = static_cast<const_data_ptr_t>(array.buffers[0]);
    const auto check = [&](auto typed) {
      using T = decltype(typed);
      for (idx_t i = begin; i < end; i++) {
        if (validity && !((validity[i / 8] >> (i % 8)) & 1)) {
          continue;
        }
        const auto index =
          static_cast<int64_t>(LoadValue<T>(array.buffers[1], i));
        if (index < 0 || index >= limit) {
          ThrowIpc("a dictionary index is outside of its dictionary");
        }
      }
    };
    const bool is_unsigned = field.format[0] == 'C' || field.format[0] == 'S' ||
                             field.format[0] == 'I';
    switch (field.width) {
      case 1:
        return is_unsigned ? check(uint8_t()) : check(int8_t());
      case 2:
        return is_unsigned ? check(uint16_t()) : check(int16_t());
      case 4:
        return is_unsigned ? check(uint32_t()) : check(int32_t());
      default:
        return check(int64_t());
    }
  }
}

void ArrowIpcDecoder::Validate(const ArrowArray& batch,
                               std::span<const idx_t> columns) const {
  const auto& root = tree.Root();
  for (idx_t i = 0; i < static_cast<idx_t>(batch.n_children); i++) {
    const auto column = columns.empty() ? i : columns[i];
    const auto& array = *batch.children[i];
    ValidateField(root.children[column], array, array.offset, array.length, 1);
  }
}

void ArrowIpcDecoder::DecodeDictionary(const ArrowIpcMessage& message,
                                       const ArrowIpcBody& body) {
  if (message.type != ArrowIpcMessageType::DICTIONARY_BATCH) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("DecodeDictionary takes a dictionary batch"));
  }
  const auto tree_index = tree.DictionaryTree(message.dictionary_id);
  if (tree_index == DConstants::INVALID_INDEX) {
    ThrowIpc(absl::StrCat("dictionary ", message.dictionary_id,
                          " is used by no field"));
  }
  State state{message, body};
  auto decoded = std::make_shared<ArrowArrayWrapper>();
  const auto root = tree.DictionaryRoot(tree_index);
  Decode(message, body, root, state, decoded->arrow_array);
  ValidateField(root, decoded->arrow_array, 0, decoded->arrow_array.length, 1);
  const absl::MutexLock guard(dictionaries->lock);
  auto& slot = dictionaries->arrays[message.dictionary_id];
  if (message.is_delta) {
    if (!slot) {
      ThrowIpc(absl::StrCat("a delta of dictionary ", message.dictionary_id,
                            " comes before the dictionary"));
    }
    slot = AppendDictionary(tree.Field(root), slot->arrow_array,
                            decoded->arrow_array, allocator);
    return;
  }
  if (slot) {
    ThrowIpc(absl::StrCat(
      "dictionary ", message.dictionary_id,
      " is replaced, which needs the DICTIONARY_REPLACEMENT feature"));
  }
  slot = std::move(decoded);
}

void ArrowIpcDecoder::DecodeBatch(const ArrowIpcMessage& message,
                                  const ArrowIpcBody& body,
                                  std::span<const idx_t> columns,
                                  ArrowArray& out) {
  if (message.type != ArrowIpcMessageType::RECORD_BATCH) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("DecodeBatch takes a record batch"));
  }
  const auto& root = tree.Root();
  const auto count = columns.empty() ? root.children.size() : columns.size();
  auto data = new DecodedArrayData();
  out.private_data = data;
  out.release = ReleaseDecodedArray;
  out.length = message.length;
  out.null_count = 0;
  out.offset = 0;
  out.dictionary = nullptr;
  out.n_buffers = 1;
  data->buffers.push_back(nullptr);
  out.buffers = data->buffers.data();
  out.n_children = 0;
  out.children = nullptr;
  data->children.reserve(count);
  State state{message, body};
  std::vector<ColumnStart> starts;
  if (!columns.empty()) {
    ColumnStarts(message, columns, starts);
  }
  for (idx_t i = 0; i < count; i++) {
    auto child = new ArrowArray();
    child->release = nullptr;
    data->children.push_back(child);
    out.n_children = NumericCast<int64_t>(data->children.size());
    out.children = data->children.data();
    if (columns.empty()) {
      Decode(message, body, root.children[i], state, *child);
      if (child->length < message.length) {
        ThrowIpc("a column is shorter than its record batch");
      }
    } else {
      DecodeColumn(message, body, columns[i], starts[columns[i]], *child);
    }
  }
  if (validation == ArrowIpcValidation::FULL && columns.empty()) {
    Validate(out, columns);
  }
}

void ArrowIpcDecoder::DecodeColumn(const ArrowIpcMessage& message,
                                   const ArrowIpcBody& body, idx_t column,
                                   const ColumnStart& start, ArrowArray& out) {
  const auto field = tree.Root().children[column];
  State state{message, body, start.node, start.buffer, start.variadic};
  Decode(message, body, field, state, out);
  if (out.length < message.length) {
    ThrowIpc("a column is shorter than its record batch");
  }
  if (validation == ArrowIpcValidation::FULL) {
    ValidateField(field, out, 0, out.length, 1);
  }
}

int64_t ArrowIpcDecoder::CountedLength(const ArrowIpcMessage& message,
                                       const ArrowIpcBody& body,
                                       idx_t column) const {
  const auto& root = tree.Root();
  State state{message, body};
  for (idx_t i = 0; i < column; i++) {
    SkipField(root.children[i], state);
  }
  const auto& field = tree.Field(root.children[column]);
  const auto node = CheckedNode(message, state.node);
  if (state.buffer + field.ipc_buffers > message.BufferCount()) {
    ThrowIpc("a record batch has fewer buffers than its schema needs");
  }
  for (idx_t i = state.buffer; i < state.buffer + field.ipc_buffers; i++) {
    CheckedSpan(message, i, static_cast<idx_t>(message.body_length));
  }
  if (node.length < message.length) {
    ThrowIpc("a column is shorter than its record batch");
  }
  const auto length = node.length;
  const auto buffer_size = [&](idx_t index) -> idx_t {
    const auto span = message.Buffer(state.buffer + index);
    if (message.codec == ArrowIpcCodec::NONE || span.length == 0) {
      return static_cast<idx_t>(span.length);
    }
    const auto checked = CheckedSpan(message, state.buffer + index, body.size);
    const auto size = static_cast<idx_t>(checked.length);
    const auto uncompressed =
      UncompressedLength(message, body.data + checked.offset, size);
    return uncompressed == -1 ? size - sizeof(int64_t)
                              : static_cast<idx_t>(uncompressed);
  };
  const auto require = [&](idx_t index, int64_t count, int64_t width) {
    if (buffer_size(index) < static_cast<idx_t>(CheckedProduct(count, width))) {
      ThrowIpc("a record batch claims more rows than its buffers hold");
    }
  };
  const idx_t first = HasValidity(field.layout) ? 1 : 0;
  if (first && node.null_count != 0 && buffer_size(0) > 0 &&
      buffer_size(0) < BitmapBytes(length)) {
    ThrowIpc("a record batch claims more rows than its buffers hold");
  }
  switch (field.layout) {
    case ArrowIpcLayout::BOOLEAN:
      require(first, (length + 7) / 8, 1);
      break;
    case ArrowIpcLayout::FIXED:
      require(first, length, NumericCast<int64_t>(field.width));
      break;
    case ArrowIpcLayout::BINARY:
    case ArrowIpcLayout::LIST:
      require(first, length ? length + 1 : 0, 4);
      break;
    case ArrowIpcLayout::LARGE_BINARY:
    case ArrowIpcLayout::LARGE_LIST:
      require(first, length ? length + 1 : 0, 8);
      break;
    case ArrowIpcLayout::VIEW:
      require(first, length, 16);
      break;
    case ArrowIpcLayout::LIST_VIEW:
      require(first, length, 4);
      require(first + 1, length, 4);
      break;
    case ArrowIpcLayout::LARGE_LIST_VIEW:
      require(first, length, 8);
      require(first + 1, length, 8);
      break;
    case ArrowIpcLayout::SPARSE_UNION:
    case ArrowIpcLayout::DENSE_UNION:
      require(0, length, 1);
      break;
    default:
      break;
  }
  return message.length;
}

void ArrowIpcDecoder::ColumnStarts(const ArrowIpcMessage& message,
                                   std::span<const idx_t> columns,
                                   std::vector<ColumnStart>& starts) const {
  const auto& root = tree.Root();
  const auto count = *absl::c_max_element(columns) + 1;
  if (count > root.children.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("A projected Arrow IPC column is out of range"));
  }
  ArrowIpcBody body;
  State state{message, body};
  starts.resize(count + 1);
  for (idx_t i = 0; i < count; i++) {
    starts[i] = {state.node, state.buffer, state.variadic};
    SkipField(root.children[i], state);
  }
  starts[count] = {state.node, state.buffer, state.variadic};
}

void ArrowIpcDecoder::ColumnRanges(
  const ArrowIpcMessage& message, std::span<const idx_t> columns,
  std::vector<std::pair<idx_t, idx_t>>& ranges) const {
  if (columns.empty()) {
    return;
  }
  std::vector<ColumnStart> starts;
  ColumnStarts(message, columns, starts);
  for (const auto column : columns) {
    const auto begin = starts[column].buffer;
    const auto end = starts[column + 1].buffer;
    if (end > message.BufferCount()) {
      ThrowIpc("a record batch has fewer buffers than its schema needs");
    }
    for (idx_t i = begin; i < end; i++) {
      const auto span =
        CheckedSpan(message, i, static_cast<idx_t>(message.body_length));
      if (span.length > 0) {
        ranges.emplace_back(static_cast<idx_t>(span.offset),
                            static_cast<idx_t>(span.offset + span.length));
      }
    }
  }
}

//===--------------------------------------------------------------------===//
// Encoding
//===--------------------------------------------------------------------===//

namespace {

using Ref = FlatBufferBuilder::Ref;

Ref EncodeMetadata(FlatBufferBuilder& builder, const char* metadata) {
  std::vector<Ref> entries;
  ArrowMetadataWalk(
    metadata, [&](idx_t count) { entries.reserve(count); },
    [&](std::string_view key, std::string_view value) {
      const auto key_ref = builder.CreateString(key);
      const auto value_ref = builder.CreateString(value);
      builder.StartTable();
      builder.AddOffset(0, key_ref);
      builder.AddOffset(1, value_ref);
      entries.push_back(builder.EndTable());
    });
  return builder.CreateOffsetVector(entries);
}

Ref EmptyTable(FlatBufferBuilder& builder) {
  builder.StartTable();
  return builder.EndTable();
}

Ref UnitTable(FlatBufferBuilder& builder, int16_t unit) {
  builder.StartTable();
  builder.AddScalar<int16_t>(0, unit);
  return builder.EndTable();
}

Ref EncodeType(FlatBufferBuilder& builder, const ArrowSchema& schema,
               uint8_t& type_id) {
  const std::string_view format = schema.format;
  const auto int_table = [&](int32_t bits, bool is_signed) {
    type_id = TYPE_INT;
    builder.StartTable();
    builder.AddScalar<int32_t>(0, bits);
    builder.AddScalar<uint8_t>(1, is_signed);
    return builder.EndTable();
  };
  const auto float_table = [&](int16_t precision) {
    type_id = TYPE_FLOAT;
    builder.StartTable();
    builder.AddScalar<int16_t>(0, precision);
    return builder.EndTable();
  };
  const auto empty = [&](uint8_t id) {
    type_id = id;
    return EmptyTable(builder);
  };
  if (format.size() == 1) {
    switch (format[0]) {
      case 'n':
        return empty(TYPE_NULL);
      case 'b':
        return empty(TYPE_BOOL);
      case 'c':
        return int_table(8, true);
      case 'C':
        return int_table(8, false);
      case 's':
        return int_table(16, true);
      case 'S':
        return int_table(16, false);
      case 'i':
        return int_table(32, true);
      case 'I':
        return int_table(32, false);
      case 'l':
        return int_table(64, true);
      case 'L':
        return int_table(64, false);
      case 'e':
        return float_table(0);
      case 'f':
        return float_table(1);
      case 'g':
        return float_table(2);
      case 'z':
        return empty(TYPE_BINARY);
      case 'u':
        return empty(TYPE_UTF8);
      case 'Z':
        return empty(TYPE_LARGE_BINARY);
      case 'U':
        return empty(TYPE_LARGE_UTF8);
      default:
        break;
    }
  } else if (format == "vz") {
    return empty(TYPE_BINARY_VIEW);
  } else if (format == "vu") {
    return empty(TYPE_UTF8_VIEW);
  } else if (format == "tdD" || format == "tdm") {
    type_id = TYPE_DATE;
    return UnitTable(builder, format[2] == 'D' ? 0 : 1);
  } else if (format.size() == 3 && format.starts_with("tt")) {
    type_id = TYPE_TIME;
    const auto unit = UnitOf(format[2]);
    builder.StartTable();
    builder.AddScalar<int16_t>(0, unit);
    builder.AddScalar<int32_t>(1, unit <= 1 ? 32 : 64);
    return builder.EndTable();
  } else if (format.size() >= 4 && format.starts_with("ts") &&
             format[3] == ':') {
    type_id = TYPE_TIMESTAMP;
    const auto timezone = format.substr(4);
    Ref zone = timezone.empty() ? 0 : builder.CreateString(timezone);
    builder.StartTable();
    builder.AddScalar<int16_t>(0, UnitOf(format[2]));
    if (zone) {
      builder.AddOffset(1, zone);
    }
    return builder.EndTable();
  } else if (format.size() == 3 && format.starts_with("tD")) {
    type_id = TYPE_DURATION;
    return UnitTable(builder, UnitOf(format[2]));
  } else if (format == "tiM" || format == "tiD" || format == "tin") {
    type_id = TYPE_INTERVAL;
    return UnitTable(builder, format[2] == 'M' ? 0 : format[2] == 'D' ? 1 : 2);
  } else if (format.starts_with("d:")) {
    type_id = TYPE_DECIMAL;
    const char* cursor = schema.format + 2;
    const auto precision = ParseNumber(cursor);
    cursor++;
    const auto scale = ParseNumber(cursor);
    idx_t bits = 128;
    if (*cursor == ',') {
      cursor++;
      bits = ParseNumber(cursor);
    }
    builder.StartTable();
    builder.AddScalar<int32_t>(0, NumericCast<int32_t>(precision));
    builder.AddScalar<int32_t>(1, NumericCast<int32_t>(scale));
    builder.AddScalar<int32_t>(2, NumericCast<int32_t>(bits));
    return builder.EndTable();
  } else if (format.starts_with("w:")) {
    type_id = TYPE_FIXED_BINARY;
    const char* cursor = schema.format + 2;
    const auto width = ParseNumber(cursor);
    builder.StartTable();
    builder.AddScalar<int32_t>(0, NumericCast<int32_t>(width));
    return builder.EndTable();
  } else if (format == "+l") {
    return empty(TYPE_LIST);
  } else if (format == "+L") {
    return empty(TYPE_LARGE_LIST);
  } else if (format == "+vl") {
    return empty(TYPE_LIST_VIEW);
  } else if (format == "+vL") {
    return empty(TYPE_LARGE_LIST_VIEW);
  } else if (format.starts_with("+w:")) {
    type_id = TYPE_FIXED_LIST;
    const char* cursor = schema.format + 3;
    const auto size = ParseNumber(cursor);
    builder.StartTable();
    builder.AddScalar<int32_t>(0, NumericCast<int32_t>(size));
    return builder.EndTable();
  } else if (format == "+s") {
    return empty(TYPE_STRUCT);
  } else if (format == "+m") {
    type_id = TYPE_MAP;
    builder.StartTable();
    builder.AddScalar<uint8_t>(
      0, (schema.flags & ARROW_FLAG_MAP_KEYS_SORTED) ? 1 : 0);
    return builder.EndTable();
  } else if (format == "+r") {
    return empty(TYPE_RUN_END);
  } else if (format.starts_with("+us:") || format.starts_with("+ud:")) {
    type_id = TYPE_UNION;
    ArrowIpcField field;
    LayoutOf(schema.format, field);
    std::vector<int32_t> ids(field.union_type_ids.begin(),
                             field.union_type_ids.end());
    const auto ids_ref = builder.CreateVector(ids.data(), ids.size(),
                                              sizeof(int32_t), sizeof(int32_t));
    builder.StartTable();
    builder.AddScalar<int16_t>(0, format[2] == 'd' ? 1 : 0);
    builder.AddOffset(1, ids_ref);
    return builder.EndTable();
  }
  ThrowIpc(absl::StrCat("the format \"", format, "\" cannot be written"));
}

Ref EncodeField(FlatBufferBuilder& builder, const ArrowSchema& schema) {
  if (schema.dictionary) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Arrow IPC output does not write dictionary encoded fields"));
  }
  std::vector<Ref> children;
  for (int64_t i = 0; i < schema.n_children; i++) {
    children.push_back(EncodeField(builder, *schema.children[i]));
  }
  const auto children_ref = builder.CreateOffsetVector(children);
  const auto name = builder.CreateString(schema.name ? schema.name : "");
  const auto metadata =
    schema.metadata ? EncodeMetadata(builder, schema.metadata) : 0;
  uint8_t type_id = TYPE_NONE;
  const auto type = EncodeType(builder, schema, type_id);
  builder.StartTable();
  builder.AddOffset(FIELD_NAME, name);
  builder.AddScalar<uint8_t>(FIELD_NULLABLE,
                             (schema.flags & ARROW_FLAG_NULLABLE) ? 1 : 0);
  builder.AddScalar<uint8_t>(FIELD_TYPE_TYPE, type_id);
  builder.AddOffset(FIELD_TYPE, type);
  builder.AddOffset(FIELD_CHILDREN, children_ref);
  if (metadata) {
    builder.AddOffset(FIELD_METADATA, metadata);
  }
  return builder.EndTable();
}

Ref EncodeSchemaTable(FlatBufferBuilder& builder, const ArrowSchema& schema,
                      bool compressed_body) {
  std::vector<Ref> fields;
  for (int64_t i = 0; i < schema.n_children; i++) {
    fields.push_back(EncodeField(builder, *schema.children[i]));
  }
  const auto fields_ref = builder.CreateOffsetVector(fields);
  const auto metadata =
    schema.metadata ? EncodeMetadata(builder, schema.metadata) : 0;
  Ref features = 0;
  if (compressed_body) {
    const int64_t compressed = FEATURE_COMPRESSED_BODY;
    features = builder.CreateVector(&compressed, 1, sizeof(compressed),
                                    sizeof(compressed));
  }
  builder.StartTable();
  builder.AddOffset(SCHEMA_FIELDS, fields_ref);
  if (metadata) {
    builder.AddOffset(SCHEMA_METADATA, metadata);
  }
  if (features) {
    builder.AddOffset(SCHEMA_FEATURES, features);
  }
  return builder.EndTable();
}

std::string EncodeMessage(FlatBufferBuilder& builder, ArrowIpcMessageType type,
                          Ref header, int64_t body_length) {
  builder.StartTable();
  builder.AddScalar<int64_t>(MESSAGE_BODY_LENGTH, body_length);
  builder.AddOffset(MESSAGE_HEADER, header);
  builder.AddScalar<int16_t>(MESSAGE_VERSION, ARROW_IPC_METADATA_V5);
  builder.AddScalar<uint8_t>(MESSAGE_HEADER_TYPE, static_cast<uint8_t>(type));
  return ArrowIpcEncapsulate(builder.Finish(builder.EndTable()));
}

}  // namespace

std::string ArrowIpcEncapsulate(std::string_view flatbuffer) {
  const auto padded = AlignValue<idx_t, 8>(flatbuffer.size());
  const auto length = NumericCast<int32_t>(padded);
  const auto size = 2 * sizeof(uint32_t) + padded;
  std::string result;
  result.resize_and_overwrite(size, [&](char* out, size_t) {
    memcpy(out, &ARROW_IPC_CONTINUATION, sizeof(uint32_t));
    memcpy(out + sizeof(uint32_t), &length, sizeof(length));
    memcpy(out + 2 * sizeof(uint32_t), flatbuffer.data(), flatbuffer.size());
    memset(out + 2 * sizeof(uint32_t) + flatbuffer.size(), 0,
           padded - flatbuffer.size());
    return size;
  });
  return result;
}

ArrowIpcEncoder::ArrowIpcEncoder(const ArrowSchema& schema)
  : tree(schema, {}) {}

std::string ArrowIpcEncoder::EncodeSchema(const ArrowSchema& schema,
                                          bool compressed_body) {
  FlatBufferBuilder builder;
  const auto table = EncodeSchemaTable(builder, schema, compressed_body);
  return EncodeMessage(builder, ArrowIpcMessageType::SCHEMA, table, 0);
}

std::string ArrowIpcEncoder::EncodeBatch(
  const ArrowIpcCollectedBatch& batch,
  std::span<const ArrowIpcBufferSpan> spans, ArrowIpcCodec codec,
  int64_t body_length) {
  D_ASSERT(spans.size() == batch.buffers.size());
  FlatBufferBuilder builder;
  Ref compression = 0;
  if (codec != ArrowIpcCodec::NONE) {
    builder.StartTable();
    builder.AddScalar<int8_t>(0, codec == ArrowIpcCodec::ZSTD ? 1 : 0);
    builder.AddScalar<int8_t>(1, 0);
    compression = builder.EndTable();
  }
  const auto buffers = builder.CreateVector(spans.data(), spans.size(),
                                            sizeof(ArrowIpcBufferSpan), 8);
  const auto nodes = builder.CreateVector(
    batch.nodes.data(), batch.nodes.size(), sizeof(ArrowIpcFieldNode), 8);
  builder.StartTable();
  builder.AddScalar<int64_t>(BATCH_LENGTH, batch.length);
  builder.AddOffset(BATCH_NODES, nodes);
  builder.AddOffset(BATCH_BUFFERS, buffers);
  if (compression) {
    builder.AddOffset(BATCH_COMPRESSION, compression);
  }
  const auto table = builder.EndTable();
  return EncodeMessage(builder, ArrowIpcMessageType::RECORD_BATCH, table,
                       body_length);
}

std::string ArrowIpcEncoder::EncodeFooter(
  const ArrowSchema& schema, std::span<const ArrowIpcBlock> record_batches,
  bool compressed_body) {
  FlatBufferBuilder builder;
  const auto schema_table = EncodeSchemaTable(builder, schema, compressed_body);
  const auto blocks = builder.CreateVector(
    record_batches.data(), record_batches.size(), sizeof(ArrowIpcBlock), 8);
  const auto dictionaries =
    builder.CreateVector(nullptr, 0, sizeof(ArrowIpcBlock), 8);
  builder.StartTable();
  builder.AddOffset(FOOTER_SCHEMA, schema_table);
  builder.AddOffset(FOOTER_DICTIONARIES, dictionaries);
  builder.AddOffset(FOOTER_RECORD_BATCHES, blocks);
  builder.AddScalar<int16_t>(FOOTER_VERSION, ARROW_IPC_METADATA_V5);
  return std::string(builder.Finish(builder.EndTable()));
}

std::string ArrowIpcEncoder::EndOfStream() {
  std::string result;
  result.resize_and_overwrite(2 * sizeof(uint32_t), [](char* out, size_t size) {
    memcpy(out, &ARROW_IPC_CONTINUATION, sizeof(uint32_t));
    memset(out + sizeof(uint32_t), 0, sizeof(uint32_t));
    return size;
  });
  return result;
}

void ArrowIpcEncoder::Collect(const ArrowArray& batch,
                              ArrowIpcCollectedBatch& out) const {
  out.length = batch.length;
  out.nodes.clear();
  out.buffers.clear();
  const auto& root = tree.Root();
  if (static_cast<idx_t>(batch.n_children) != root.children.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Arrow IPC batch does not match its schema"));
  }
  for (idx_t i = 0; i < root.children.size(); i++) {
    CollectField(*batch.children[i], root.children[i], out);
  }
}

void ArrowIpcEncoder::CollectField(const ArrowArray& array, idx_t field_index,
                                   ArrowIpcCollectedBatch& out) const {
  const auto& field = tree.Field(field_index);
  if (array.offset != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Arrow IPC output takes arrays without an offset"));
  }
  const auto length = array.length;
  out.nodes.push_back({length, std::max<int64_t>(array.null_count, 0)});
  idx_t buffer = 0;
  const auto add = [&](idx_t size, bool validity) {
    const auto data = static_cast<const_data_ptr_t>(array.buffers[buffer++]);
    out.buffers.push_back({data, data ? size : 0, validity, length});
  };
  const auto offset_width = OffsetWidth(field.layout);
  if (HasValidity(field.layout)) {
    add(array.null_count == 0 ? 0 : BitmapBytes(length), true);
  }
  switch (field.layout) {
    case ArrowIpcLayout::BOOLEAN:
      add(BitmapBytes(length), false);
      break;
    case ArrowIpcLayout::FIXED:
      add(static_cast<idx_t>(length) * field.width, false);
      break;
    case ArrowIpcLayout::BINARY:
    case ArrowIpcLayout::LARGE_BINARY: {
      const auto offsets = array.buffers[1];
      int64_t data_size = 0;
      if (offsets && length > 0) {
        data_size =
          LoadOffset(offsets, static_cast<idx_t>(length), offset_width);
      }
      add((static_cast<idx_t>(length) + 1) * offset_width, false);
      add(static_cast<idx_t>(data_size), false);
      break;
    }
    case ArrowIpcLayout::LIST:
    case ArrowIpcLayout::LARGE_LIST:
      add((static_cast<idx_t>(length) + 1) * offset_width, false);
      break;
    case ArrowIpcLayout::SPARSE_UNION:
      add(static_cast<idx_t>(length), false);
      break;
    case ArrowIpcLayout::DENSE_UNION:
      add(static_cast<idx_t>(length), false);
      add(static_cast<idx_t>(length) * 4, false);
      break;
    case ArrowIpcLayout::VIEW:
    case ArrowIpcLayout::LIST_VIEW:
    case ArrowIpcLayout::LARGE_LIST_VIEW:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Arrow IPC output does not write the Arrow view type \"",
                field.format, "\""));
    default:
      break;
  }
  for (idx_t i = 0; i < field.children.size(); i++) {
    CollectField(*array.children[i], field.children[i], out);
  }
}

}  // namespace duckdb
