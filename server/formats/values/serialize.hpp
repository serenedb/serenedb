////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <absl/functional/function_ref.h>

#include <array>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/csv_quoting.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/formats/rows/writer.hpp"
#include "server/formats/values/nested_text.hpp"
#include "server/formats/values/text.hpp"
#include "server/function/types/bytea.hpp"

namespace irs::pg {

enum class VarFormat : int16_t {
  Text = 0,
  Binary = 1,
  CopyText = 2,
  CopyCsv = 3,
  CopyCsvQuoted = 4,
};

// TODO: consider optimizing with type-switch + UnifiedVectorFormat per column
// instead of RecursiveUnifiedVectorFormat (avoids recursive child traversal
// for scalar types, and can lazily create child format for arrays).
using SerializationFunction = bool (*)(
  struct SerializationContext& context,
  const duckdb::RecursiveUnifiedVectorFormat& vdata, duckdb::idx_t row);

struct RecordSerializers {
  duckdb::LogicalType type;
  std::vector<SerializationFunction> functions;
  std::vector<uint64_t> oids;
};

using TypesSerializationCache =
  irs::containers::NodeHashMap<const duckdb::LogicalTypeInfo*,
                               RecordSerializers>;

struct SerializationCaches {
  TypesSerializationCache types;
  std::optional<sdb::pg::RegTexts> reg_texts;
  std::optional<duckdb::bignum::Text> bignum_text;
};

struct SerializationSettings {
  std::shared_ptr<const duckdb::TimestampTzZone> tz_zone;
  int8_t extra_float_digits = 0;
  ByteaOutput bytea_output;
  char csv_quote = '"';
  char csv_escape = '"';
  bool csv_single_column = false;
  // The session a regclass / regnamespace rendering resolves through.
  duckdb::ClientContext* client = nullptr;
  duckdb::TextEscaping copy_escaping;
  std::string copy_delim = "\t";
  std::string copy_null = "\\N";
  std::string copy_newline = "\n";
  duckdb::ByteSet csv_specials;
};

struct RemoteType {
  uint32_t oid = 0;
  std::vector<RemoteType> children;
};

struct SerializationContext : SerializationSettings {
  duckdb::message::Writer* writer = nullptr;
  std::unique_ptr<SerializationCaches> caches;
  std::vector<duckdb::RecursiveUnifiedVectorFormat> decoded;
  duckdb::idx_t decoded_begin = 0;
  const RemoteType* remote = nullptr;
};

inline constexpr size_t kMaxMessageSize = std::numeric_limits<int32_t>::max();

inline constexpr size_t kIntStrMaxLen = 22;

[[noreturn]] void ThrowMessageTooLarge();

IRS_FORCE_INLINE inline void CheckMessageSize(size_t size) {
  if (size > kMaxMessageSize) [[unlikely]] {
    ThrowMessageTooLarge();
  }
}

inline constexpr size_t kMaxColumns = std::numeric_limits<int16_t>::max();

[[noreturn]] void ThrowTooManyColumns(size_t columns, size_t limit);

IRS_FORCE_INLINE inline void CheckColumnCount(size_t columns,
                                              size_t limit = kMaxColumns) {
  if (columns > limit) [[unlikely]] {
    ThrowTooManyColumns(columns, limit);
  }
}

inline constexpr size_t kMaxParameters = std::numeric_limits<uint16_t>::max();

[[noreturn]] void ThrowTooManyParameters(size_t parameters, size_t limit);

IRS_FORCE_INLINE inline void CheckParameterCount(size_t parameters) {
  size_t limit = kMaxParameters;
  SDB_IF_FAILURE("parameter_limit_100") { limit = 100; }
  if (parameters > limit) [[unlikely]] {
    ThrowTooManyParameters(parameters, limit);
  }
}

inline bool IsUtcTimeZoneName(std::string_view name) noexcept {
  return name == "UTC" || name == "GMT" || name == "Etc/UTC";
}

struct OutputSettings {
  std::shared_ptr<const duckdb::TimestampTzZone> tz_zone;
  int8_t extra_float_digits = 0;
  ByteaOutput bytea_output{};
};

OutputSettings ReadOutputSettings(duckdb::ClientContext& client);
void FillContext(duckdb::ClientContext& client, SerializationContext& context,
                 const OutputSettings& settings);
void FillContext(duckdb::ClientContext& client, SerializationContext& context);

SerializationFunction GetSerialization(const duckdb::LogicalType& type,
                                       SerializationContext& context);

class TextNode;

struct RowShape {
  char tag = '\0';
  char group_tag = '\0';
  bool field_count = false;
  bool delimited = false;
  std::string_view first;
  std::string_view before;
  std::string_view after;
};

struct ColumnSerializer {
  using Write = void (*)(SerializationContext& context,
                         const duckdb::RecursiveUnifiedVectorFormat& vdata,
                         duckdb::idx_t begin, duckdb::idx_t end,
                         uint8_t** cursors);
  using Size = void (*)(const SerializationContext& context,
                        const duckdb::RecursiveUnifiedVectorFormat& vdata,
                        duckdb::idx_t begin, duckdb::idx_t end,
                        uint32_t* sizes);

  Write write = nullptr;
  Size size = nullptr;
  size_t fixed = 0;
  SerializationFunction field = nullptr;
};

class ChunkSerializer {
 public:
  ChunkSerializer(std::span<const duckdb::LogicalType> types,
                  std::span<const VarFormat> formats,
                  SerializationContext& context,
                  std::span<const RemoteType> remote = {});
  ~ChunkSerializer();

  void Write(duckdb::message::Buffer& out, SerializationContext& context,
             const duckdb::DataChunk& chunk, duckdb::idx_t begin,
             duckdb::idx_t end, const RowShape& shape);

 private:
  struct ScratchField {
    duckdb::message::Chunk* chunk;
    size_t offset;
    size_t size;
  };

  struct Binding {
    ChunkSerializer* self = nullptr;
    SerializationContext* context = nullptr;
    size_t column = 0;
  };

  static void ExactSize(const duckdb::TextColumn& column, duckdb::idx_t begin,
                        duckdb::idx_t count, uint32_t* sizes);
  static void ExactWrite(const duckdb::TextColumn& column, duckdb::idx_t begin,
                         duckdb::idx_t count, char** cursors) {
    BoundedRender(column.state, begin, count, cursors);
  }
  static void BoundedRender(const void* state, duckdb::idx_t begin,
                            duckdb::idx_t count, char** cursors);
  static void FieldSize(const duckdb::TextColumn& column, duckdb::idx_t begin,
                        duckdb::idx_t count, uint32_t* sizes);
  static void FieldWrite(const duckdb::TextColumn& column, duckdb::idx_t begin,
                         duckdb::idx_t count, char** cursors);

  std::vector<ColumnSerializer> _columns;
  std::vector<std::unique_ptr<TextNode>> _nodes;
  std::vector<bool> _framed;
  std::vector<Binding> _bindings;
  std::vector<duckdb::TextRenderedColumn> _rendered;
  std::vector<duckdb::TextColumn> _text;
  std::vector<std::vector<ScratchField>> _fields;
  std::vector<RemoteType> _remote;
  duckdb::TextRows _rows;
  duckdb::message::Buffer _scratch{1 << 10, 1 << 20};
};

void RenderText(SerializationContext& context, const duckdb::DataChunk& input,
                duckdb::DataChunk& output);

void SetCopyText(SerializationContext& context, std::string delim,
                 std::string null_str, std::string new_line = "\n",
                 char comment = '\0');

void SerializeCopyTextHeader(SerializationContext& context,
                             std::span<const duckdb::Identifier> names);

void SetCopyCsv(SerializationContext& context, std::string delim, char quote,
                char escape, std::string null_str, std::string new_line,
                bool single_column, char comment = '\0');

void SerializeCopyCsvHeader(SerializationContext& context,
                            std::span<const duckdb::Identifier> names);

void ByteaOutHex(char* buf, std::string_view value);

enum class ByteaEscape : uint8_t {
  Output,
  Encode,
};

char* ByteaOutEscape(char* out, std::string_view value,
                     ByteaEscape form = ByteaEscape::Output);

size_t ByteaOutEscapeLength(std::string_view value,
                            ByteaEscape form = ByteaEscape::Output);

}  // namespace irs::pg
