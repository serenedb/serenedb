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

#include "server/formats/avro/copy.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/string_copy.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/formats/avro/binary.hpp"
#include "server/formats/avro/read_avro.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/copy/rows_writer.hpp"
#include "server/formats/field_ids.hpp"

namespace duckdb {

constexpr std::initializer_list<BlockCodec> AVRO_BLOCK_CODECS = {
  BlockCodec::DEFLATE, BlockCodec::SNAPPY, BlockCodec::ZSTD};

namespace {

constexpr idx_t AVRO_BLOCK_SIZE = 256 * 1024;
constexpr idx_t AVRO_UUID_SIZE = 16;
constexpr uint8_t AVRO_NULL_BRANCH = 0;
constexpr uint8_t AVRO_VALUE_BRANCH = 2;
constexpr uint8_t AVRO_ARRAY_END = 0;

struct AvroWriteSchema;
class AvroColumnEncoder;

struct AvroTypeInfo {
  const char* type;
  const char* logical_type;
  bool adjust_to_utc;
  std::unique_ptr<AvroColumnEncoder> (*encoder)(const AvroWriteSchema& schema);

  bool Named() const {
    const std::string_view name(type);
    return name == "record" || name == "fixed";
  }
};

const AvroTypeInfo& AvroTypeOf(const LogicalType& type);

uint32_t MinBytesRequiredForDecimal(int32_t precision) {
  static constexpr int32_t BITS_REQUIRED[] = {
    0,  4,  7,  10, 14,  17,  20,  24,  27,  30,  34,  37,  40,
    44, 47, 50, 54, 57,  60,  64,  67,  70,  74,  77,  80,  84,
    87, 90, 94, 97, 100, 103, 107, 110, 113, 117, 120, 123, 127};
  return (BITS_REQUIRED[precision] + 1 + 7) / 8;
}

bool IsAvroIdentifier(const std::string& name) {
  if (name.empty()) {
    return false;
  }
  for (idx_t i = 0; i < name.size(); i++) {
    const auto c = name[i];
    if (!(absl::ascii_isalpha(c) || c == '_' ||
          (i && absl::ascii_isdigit(c)))) {
      return false;
    }
  }
  return true;
}

struct AvroWriteSchema {
  LogicalType type;
  bool nullable = false;
  bool has_field_id = false;
  int32_t field_id = 0;
  std::string field;
  std::string name;
  idx_t entry = 0;
  std::vector<AvroWriteSchema> children;
};

void WriteAvroValueType(JSONStringWriter& writer,
                        const AvroWriteSchema& schema);

void WriteAvroType(JSONStringWriter& writer, const AvroWriteSchema& schema) {
  if (!schema.nullable) {
    WriteAvroValueType(writer, schema);
    return;
  }
  writer.StartArray();
  writer.String("null");
  WriteAvroValueType(writer, schema);
  writer.EndArray();
}

void WriteAvroField(JSONStringWriter& writer, const AvroWriteSchema& field) {
  writer.StartObject();
  writer.Key("name");
  writer.String(field.field);
  writer.Key("type");
  WriteAvroType(writer, field);
  if (field.has_field_id) {
    writer.Key("field-id");
    writer.SignedInteger(field.field_id);
  }
  writer.EndObject();
}

void StartAvroFixed(JSONStringWriter& writer, const std::string& name,
                    idx_t size, const char* logical_type) {
  writer.StartObject();
  writer.Key("type");
  writer.String("fixed");
  writer.Key("name");
  writer.String(name);
  writer.Key("size");
  writer.UnsignedInteger(size);
  writer.Key("logicalType");
  writer.String(logical_type);
}

void WriteAvroValueType(JSONStringWriter& writer,
                        const AvroWriteSchema& schema) {
  auto& type = schema.type;
  const auto& info = AvroTypeOf(type);
  switch (type.id()) {
    case LogicalTypeId::STRUCT:
      writer.StartObject();
      writer.Key("type");
      writer.String("record");
      writer.Key("name");
      writer.String(schema.name);
      writer.Key("fields");
      writer.StartArray();
      for (auto& field : schema.children) {
        WriteAvroField(writer, field);
      }
      writer.EndArray();
      writer.EndObject();
      break;
    case LogicalTypeId::LIST:
    case LogicalTypeId::MAP: {
      auto& items = schema.children[0];
      writer.StartObject();
      writer.Key("type");
      writer.String("array");
      if (items.has_field_id) {
        writer.Key("element-id");
        writer.SignedInteger(items.field_id);
      }
      if (info.logical_type) {
        writer.Key("logicalType");
        writer.String(info.logical_type);
      }
      writer.Key("items");
      WriteAvroType(writer, items);
      writer.EndObject();
      break;
    }
    case LogicalTypeId::DECIMAL: {
      const auto width = DecimalType::GetWidth(type);
      StartAvroFixed(writer, schema.name, MinBytesRequiredForDecimal(width),
                     info.logical_type);
      writer.Key("precision");
      writer.UnsignedInteger(width);
      writer.Key("scale");
      writer.UnsignedInteger(DecimalType::GetScale(type));
      writer.EndObject();
      break;
    }
    case LogicalTypeId::UUID:
      StartAvroFixed(writer, schema.name, AVRO_UUID_SIZE, info.logical_type);
      writer.EndObject();
      break;
    default:
      if (!info.logical_type) {
        writer.String(info.type);
        break;
      }
      writer.StartObject();
      writer.Key("type");
      writer.String(info.type);
      writer.Key("logicalType");
      writer.String(info.logical_type);
      if (info.adjust_to_utc) {
        writer.Key("adjust-to-utc");
        writer.Boolean(true);
      }
      writer.EndObject();
      break;
  }
}

struct JSONSchemaGenerator {
 private:
  struct MapKeyValueIds {
    int64_t key_id;
    int64_t value_id;
  };

 public:
  JSONSchemaGenerator(std::span<const Identifier> names,
                      std::span<const LogicalType> types)
    : names(names), types(types) {}

 public:
  void ParseFieldIds(const identifier_map_t<std::vector<Value>>& options) {
    auto it = options.find("field_ids");
    if (it == options.end()) {
      return;
    }
    if (it->second.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("FIELD_IDS can not be provided without a value"));
    }
    field_ids = FieldID::Parse(it->second[0], names, types, "list");
  }

  void ParseRootName(const identifier_map_t<std::vector<Value>>& options) {
    auto it = options.find("root_name");
    if (it == options.end()) {
      return;
    }
    if (it->second.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("ROOT_NAME can not be provided without a value"));
    }
    auto& value = it->second[0];
    if (value.type().id() != LogicalTypeId::VARCHAR) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("'ROOT_NAME' is expected to be provided as VARCHAR, this is "
                "used for the name of the top level 'record'"));
    }
    root_name = value.GetValue<std::string>();
  }

  void ParseSanitizeFieldNames(
    const identifier_map_t<std::vector<Value>>& options) {
    auto it = options.find("sanitize_field_names");
    if (it == options.end()) {
      return;
    }
    sanitize_field_names = CopyOptionBool(it->second, it->first);
  }

  AvroWriteSchema Generate() {
    VerifyAvroName(root_name);
    VerifyNamedSchemaUniqueness(root_name);
    D_ASSERT(names.size() == types.size());
    AvroWriteSchema root;
    root.type = LogicalType(LogicalTypeId::STRUCT);
    root.name = root_name;
    irs::containers::FlatHashMap<std::string, std::string> field_names;
    irs::containers::ReserveMore(root.children, names.size());
    for (idx_t i = 0; i < names.size(); i++) {
      root.children.push_back(
        CreateStructField(names[i].GetIdentifierName(), types[i],
                          field_ids.Find(names[i]), field_names));
      root.children.back().entry = i;
    }
    return root;
  }

 private:
  void VerifyAvroName(const std::string& name) {
    if (!IsAvroIdentifier(name)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_NAME),
        ERR_MSG("'", name,
                "' is not a valid Avro identifier\nThe identifier has to match "
                "the regex: [A-Za-z_][A-Za-z0-9_]*"));
    }
  }

  void VerifyNamedSchemaUniqueness(const std::string& name) {
    auto res = named_schemas.insert(name);
    if (!res.second) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                      ERR_MSG("Avro schema by the name of '", name,
                              "' already exists, names of 'record', 'enum' and "
                              "'fixed' types have to be distinct"));
    }
  }

  std::string GenerateSchemaName(const char* base) {
    auto res = absl::StrCat(base, generated_name_id++);
    VerifyAvroName(res);
    VerifyNamedSchemaUniqueness(res);
    return res;
  }

  std::string SanitizeFieldName(
    const std::string& name,
    irs::containers::FlatHashMap<std::string, std::string>& field_names) {
    if (!sanitize_field_names) {
      return name;
    }
    if (name.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
                      ERR_MSG("Cannot sanitize an empty Avro field name"));
    }
    std::string result;
    result.reserve(name.size());
    for (idx_t i = 0; i < name.size(); i++) {
      auto c = static_cast<unsigned char>(name[i]);
      auto digit = c >= '0' && c <= '9';
      if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' ||
          (i && digit)) {
        result += c;
      } else if (digit) {
        result += '_';
        result += c;
      } else {
        absl::StrAppendFormat(&result, "_x%X", c);
      }
    }
    auto entry = field_names.emplace(result, name);
    if (!entry.second) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                      ERR_MSG("SANITIZE_FIELD_NAMES maps both '",
                              entry.first->second, "' and '", name, "' to '",
                              result, "' in the same Avro record"));
    }
    return result;
  }

  static bool HasId(optional_ptr<const FieldID> field_id) {
    return field_id && field_id->set;
  }

  static void ApplyFieldId(AvroWriteSchema& schema,
                           optional_ptr<const FieldID> field_id) {
    schema.nullable = schema.type.id() != LogicalTypeId::SQLNULL &&
                      (!field_id || field_id->nullable);
    if (HasId(field_id)) {
      schema.has_field_id = true;
      schema.field_id = field_id->field_id;
    }
  }

  AvroWriteSchema CreateStructField(
    const std::string& name, const LogicalType& type,
    optional_ptr<const FieldID> field_id,
    irs::containers::FlatHashMap<std::string, std::string>& field_names) {
    auto output_name = SanitizeFieldName(name, field_names);
    auto schema_name = output_name;
    if (type.id() == LogicalTypeId::STRUCT && HasId(field_id)) {
      schema_name = absl::StrCat("r", field_id->field_id);
    }
    auto result = CreateSchemaType(type, field_id, schema_name.c_str());
    ApplyFieldId(result, field_id);
    result.field = std::move(output_name);
    return result;
  }

  AvroWriteSchema CreateSchemaType(const LogicalType& type,
                                   optional_ptr<const FieldID> field_id,
                                   const char* preset_schema_name = nullptr) {
    const auto& info = AvroTypeOf(type);
    AvroWriteSchema result;
    result.type = type;
    switch (type.id()) {
      case LogicalTypeId::STRUCT: {
        auto& struct_children = StructType::GetChildTypes(type);
        irs::containers::FlatHashMap<std::string, std::string> field_names;
        for (idx_t i = 0; i < struct_children.size(); i++) {
          auto& child = struct_children[i];
          if (child.first == "__duckdb_empty_struct_marker") {
            continue;
          }
          result.children.push_back(CreateStructField(
            child.first.GetIdentifierName(), child.second,
            GetChildFieldIdByName(field_id, child.first), field_names));
          result.children.back().entry = i;
        }
        break;
      }
      case LogicalTypeId::LIST: {
        auto& list_child = ListType::GetChildType(type);
        auto element_field_id = GetChildFieldIdByName(field_id, "list");
        AvroWriteSchema items;
        if (list_child.id() == LogicalTypeId::STRUCT &&
            HasId(element_field_id)) {
          auto preset = absl::StrCat("r", element_field_id->field_id);
          items =
            CreateSchemaType(list_child, element_field_id, preset.c_str());
        } else {
          items = CreateSchemaType(list_child, element_field_id);
        }
        ApplyFieldId(items, element_field_id);
        result.children.push_back(std::move(items));
        break;
      }
      case LogicalTypeId::MAP: {
        auto& list_child = ListType::GetChildType(type);
        D_ASSERT(list_child.id() == LogicalTypeId::STRUCT);
        MapKeyValueIds key_value_ids;
        if (GetMapKeyValueIds(field_id, key_value_ids)) {
          auto preset = absl::StrCat("k", key_value_ids.key_id, "_v",
                                     key_value_ids.value_id);
          result.children.push_back(
            CreateSchemaType(list_child, field_id, preset.c_str()));
        } else {
          result.children.push_back(CreateSchemaType(list_child, field_id));
        }
        break;
      }
      default:
        break;
    }
    if (info.Named()) {
      if (preset_schema_name) {
        VerifyAvroName(preset_schema_name);
        VerifyNamedSchemaUniqueness(preset_schema_name);
        result.name = preset_schema_name;
      } else {
        result.name = GenerateSchemaName(info.type);
      }
    }
    return result;
  }

  optional_ptr<const FieldID> GetChildFieldIdByName(
    optional_ptr<const FieldID> parent, const Identifier& name) {
    return parent ? parent->child_field_ids.Find(name) : nullptr;
  }

  bool GetMapKeyValueIds(optional_ptr<const FieldID> field_id,
                         MapKeyValueIds& ids) {
    if (!field_id) {
      return false;
    }
    auto key = GetChildFieldIdByName(field_id, "key");
    auto value = GetChildFieldIdByName(field_id, "value");
    if (HasId(key) && HasId(value)) {
      ids.key_id = key->field_id;
      ids.value_id = value->field_id;
      return true;
    }
    return false;
  }

 private:
  std::span<const Identifier> names;
  std::span<const LogicalType> types;

  bool sanitize_field_names = false;
  std::string root_name = "root";
  ChildFieldIDs field_ids;
  idx_t generated_name_id = 0;
  irs::containers::FlatHashSet<std::string> named_schemas;
};

std::string CreateJSONSchema(const AvroWriteSchema& root) {
  JSONStringWriter writer(JSONWriteFlags::ALLOW_INF_AND_NAN);
  WriteAvroValueType(writer, root);
  return writer.ToString();
}

void VerifyFieldNames(const AvroWriteSchema& schema) {
  for (auto& child : schema.children) {
    if (schema.type.id() == LogicalTypeId::STRUCT &&
        !IsAvroIdentifier(child.field)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_NAME),
        ERR_MSG("Invalid Avro identifier \"", child.field,
                "\": field names have to match the regex "
                "[A-Za-z_][A-Za-z0-9_]*, or set SANITIZE_FIELD_NAMES"));
    }
    VerifyFieldNames(child);
  }
}

std::vector<std::pair<std::string, std::string>> ParseMetadata(
  const identifier_map_t<std::vector<Value>>& options) {
  auto it = options.find("metadata");
  if (it == options.end()) {
    return {};
  }
  if (it->second.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("METADATA can not be provided without a value"));
  }
  return CopyOptionKeyValues(it->second[0], "METADATA", false);
}

struct WriteAvroBindData final : public CopyRowsBindData {
 public:
  WriteAvroBindData(std::vector<AvroWriteSchema> columns_p,
                    std::vector<AvroMetadataEntry> metadata_p,
                    std::optional<BlockCodec> codec_p, int level_p)
    : columns(std::move(columns_p)),
      metadata(std::move(metadata_p)),
      codec(codec_p),
      level(level_p) {
    RandomEngine engine;
    engine.RandomData(data_ptr_cast(sync), AVRO_SYNC_SIZE);
  }

  std::unique_ptr<CopyRowsEncoder> MakeEncoder(
    ClientContext& context) const final;
  void WriteHeader(ClientContext&, message::Buffer& out) const final {
    std::string header;
    AvroWriteHeader(metadata, sync, header);
    message::Writer writer(out);
    writer.Write(header);
    writer.Commit(false);
  }

 public:
  std::vector<AvroWriteSchema> columns;
  std::vector<AvroMetadataEntry> metadata;
  std::optional<BlockCodec> codec;
  int level;
  char sync[AVRO_SYNC_SIZE];
};

int64_t AvroLongValue(int32_t value) { return value; }

int64_t AvroLongValue(int64_t value) { return value; }

int64_t AvroLongValue(date_t value) { return Date::EpochDays(value); }

int64_t AvroLongValue(dtime_t value) { return value.value; }

int64_t AvroLongValue(timestamp_t value) { return value.value; }

int64_t AvroLongValue(timestamp_tz_t value) { return value.value; }

int64_t AvroLongValue(timestamp_ns_t value) { return value.value; }

int64_t AvroLongValue(timestamp_tz_ns_t value) { return value.value; }

int64_t AvroLongValue(timestamp_ms_t value) {
  return value.IsFinite() ? Timestamp::FromEpochMs(value.value).value
                          : value.value;
}

struct AvroBooleanOp {
  idx_t Size(bool) const { return 1; }
  data_ptr_t Write(bool value, data_ptr_t out) const {
    *out = value ? 1 : 0;
    return out + 1;
  }
};

template<typename T>
struct AvroLongOp {
  idx_t Size(const T& value) const {
    return AvroLongSize(AvroLongValue(value));
  }
  data_ptr_t Write(const T& value, data_ptr_t out) const {
    return out + AvroWriteLong(AvroLongValue(value), out);
  }
};

template<typename T>
struct AvroFloatOp {
  idx_t Size(T) const { return sizeof(T); }
  data_ptr_t Write(T value, data_ptr_t out) const {
    absl::little_endian::Store(out, value);
    return out + sizeof(value);
  }
};

struct AvroBytesOp {
  idx_t Size(const string_t& value) const {
    const auto size = value.GetSize();
    return AvroLongSize(UnsafeNumericCast<int64_t>(size)) + size;
  }
  data_ptr_t Write(const string_t& value, data_ptr_t out) const {
    const auto size = value.GetSize();
    out += AvroWriteLong(UnsafeNumericCast<int64_t>(size), out);
    memcpy(out, value.GetData(), size);
    return out + size;
  }
  data_ptr_t Write(const string_t& value, data_ptr_t out,
                   const_data_ptr_t limit) const {
    const auto size = value.GetSize();
    out += AvroWriteLong(UnsafeNumericCast<int64_t>(size), out);
    if (out + STRING_COPY_SLACK <= limit) {
      CopyStringWithSlack(out, value);
    } else {
      memcpy(out, value.GetData(), size);
    }
    return out + size;
  }
};

struct AvroUUIDOp {
  idx_t Size(hugeint_t) const { return AVRO_UUID_SIZE; }
  data_ptr_t Write(hugeint_t value, data_ptr_t out) const {
    BaseUUID::ToBlob(value, out);
    return out + AVRO_UUID_SIZE;
  }
};

template<typename T>
struct AvroDecimalOp {
  idx_t size;

  idx_t Size(const T&) const { return size; }
  data_ptr_t Write(const T& value, data_ptr_t out) const {
    Decimal::EncodeBigEndian(value, size, out);
    return out + size;
  }
};

class AvroColumnEncoder {
 public:
  explicit AvroColumnEncoder(const AvroWriteSchema& schema)
    : type(schema.type), nullable(schema.nullable) {}
  virtual ~AvroColumnEncoder() = default;

  virtual void Measure(const Vector& vector, idx_t count, idx_t* sizes) = 0;
  virtual void Write(idx_t begin, idx_t end, data_ptr_t* cursors,
                     const const_data_ptr_t* limits) const = 0;

  virtual const LogicalType& RejectedType(idx_t row) const { return type; }

  bool Rejects(idx_t row) const { return absl::c_binary_search(rejected, row); }

 public:
  std::vector<idx_t> rejected;

 protected:
  const LogicalType type;
  const bool nullable;
  UnifiedVectorFormat format;
};

std::unique_ptr<AvroColumnEncoder> CreateAvroEncoder(
  const AvroWriteSchema& schema);

template<typename T, typename OP>
class AvroValueEncoder final : public AvroColumnEncoder {
 public:
  explicit AvroValueEncoder(const AvroWriteSchema& schema, OP op_p = OP())
    : AvroColumnEncoder(schema), op(op_p) {}

  void Measure(const Vector& vector, idx_t count, idx_t* sizes) override {
    vector.ToUnifiedFormat(format);
    rejected.clear();
    if (nullable) {
      MeasureRows<true>(count, sizes);
    } else {
      MeasureRows<false>(count, sizes);
    }
  }

  void Write(idx_t begin, idx_t end, data_ptr_t* cursors,
             const const_data_ptr_t* limits) const override {
    const bool has_limits = std::is_same_v<OP, AvroBytesOp> && limits;
    irs::ResolveFlags(
      {nullable, has_limits},
      [&]<bool NULLABLE, bool LIMITED> IRS_FORCE_INLINE {
        if constexpr (!LIMITED || std::is_same_v<OP, AvroBytesOp>) {
          WriteRows<NULLABLE, LIMITED>(begin, end, cursors, limits);
        }
      });
  }

 private:
  template<bool NULLABLE>
  void MeasureRows(idx_t count, idx_t* sizes) {
    const auto values = format.GetData<T>();
    for (idx_t row = 0; row < count; row++) {
      const auto idx = format.sel->get_index(row);
      if (format.validity.RowIsValid(idx)) {
        sizes[row] += idx_t(NULLABLE) + op.Size(values[idx]);
      } else if constexpr (NULLABLE) {
        sizes[row] += 1;
      } else {
        rejected.push_back(row);
      }
    }
  }

  template<bool NULLABLE, bool LIMITED>
  void WriteRows(idx_t begin, idx_t end, data_ptr_t* cursors,
                 const const_data_ptr_t* limits) const {
    const auto values = format.GetData<T>();
    for (idx_t row = begin; row < end; row++) {
      auto out = cursors[row - begin];
      const auto idx = format.sel->get_index(row);
      if (format.validity.RowIsValid(idx)) {
        if constexpr (NULLABLE) {
          *out++ = AVRO_VALUE_BRANCH;
        }
        if constexpr (LIMITED) {
          out = op.Write(values[idx], out, limits[row - begin]);
        } else {
          out = op.Write(values[idx], out);
        }
      } else if constexpr (NULLABLE) {
        *out++ = AVRO_NULL_BRANCH;
      }
      cursors[row - begin] = out;
    }
  }

  OP op;
};

class AvroNullEncoder final : public AvroColumnEncoder {
 public:
  using AvroColumnEncoder::AvroColumnEncoder;

  void Measure(const Vector&, idx_t, idx_t*) override { rejected.clear(); }

  void Write(idx_t, idx_t, data_ptr_t*,
             const const_data_ptr_t*) const override {}
};

class AvroStructEncoder final : public AvroColumnEncoder {
 public:
  explicit AvroStructEncoder(const AvroWriteSchema& schema)
    : AvroColumnEncoder(schema) {
    irs::containers::ReserveMore(children, schema.children.size());
    irs::containers::ReserveMore(entries, schema.children.size());
    for (auto& child : schema.children) {
      entries.push_back(child.entry);
      children.push_back(CreateAvroEncoder(child));
    }
  }

  void Measure(const Vector& vector, idx_t count, idx_t* sizes) override {
    vector.ToUnifiedFormat(format);
    rejected.clear();
    auto& child_vectors = StructVector::GetEntries(vector);
    child_sizes.assign(count, 0);
    auto children_rejected = false;
    for (idx_t i = 0; i < children.size(); i++) {
      children[i]->Measure(child_vectors[entries[i]], count,
                           child_sizes.data());
      children_rejected = children_rejected || !children[i]->rejected.empty();
    }
    const idx_t branch = nullable ? 1 : 0;
    for (idx_t row = 0; row < count; row++) {
      if (format.validity.RowIsValid(format.sel->get_index(row))) {
        sizes[row] += branch + child_sizes[row];
        if (children_rejected && RejectingChild(row)) {
          rejected.push_back(row);
        }
      } else if (nullable) {
        sizes[row] += 1;
      } else {
        rejected.push_back(row);
      }
    }
  }

  void Write(idx_t begin, idx_t end, data_ptr_t* cursors,
             const const_data_ptr_t*) const override {
    idx_t skipped = 0;
    bool all_valid = true;
    for (idx_t row = begin; row < end; row++) {
      auto& out = cursors[row - begin];
      if (format.validity.RowIsValid(format.sel->get_index(row))) {
        if (nullable) {
          *out++ = AVRO_VALUE_BRANCH;
        }
      } else {
        if (nullable) {
          *out++ = AVRO_NULL_BRANCH;
        }
        skipped += child_sizes[row];
        all_valid = false;
      }
    }
    if (all_valid) {
      for (auto& child : children) {
        child->Write(begin, end, cursors, nullptr);
      }
      return;
    }
    discarded.resize(skipped + 1);
    kept.resize(end - begin);
    auto at = discarded.data();
    for (idx_t row = begin; row < end; row++) {
      if (!format.validity.RowIsValid(format.sel->get_index(row))) {
        kept[row - begin] = cursors[row - begin];
        cursors[row - begin] = at;
        at += child_sizes[row];
      }
    }
    for (auto& child : children) {
      child->Write(begin, end, cursors, nullptr);
    }
    for (idx_t row = begin; row < end; row++) {
      if (!format.validity.RowIsValid(format.sel->get_index(row))) {
        cursors[row - begin] = kept[row - begin];
      }
    }
  }

  const LogicalType& RejectedType(idx_t row) const override {
    if (format.validity.RowIsValid(format.sel->get_index(row))) {
      auto child = RejectingChild(row);
      if (child) {
        return child->RejectedType(row);
      }
    }
    return type;
  }

 private:
  optional_ptr<const AvroColumnEncoder> RejectingChild(idx_t row) const {
    return irs::FindIf(children,
                       [&](const auto& child) { return child->Rejects(row); });
  }

 private:
  std::vector<idx_t> entries;
  std::vector<std::unique_ptr<AvroColumnEncoder>> children;
  std::vector<idx_t> child_sizes;
  mutable std::vector<data_t> discarded;
  mutable std::vector<data_ptr_t> kept;
};

class AvroListEncoder final : public AvroColumnEncoder {
 public:
  explicit AvroListEncoder(const AvroWriteSchema& schema)
    : AvroColumnEncoder(schema), items(CreateAvroEncoder(schema.children[0])) {}

  void Measure(const Vector& vector, idx_t count, idx_t* sizes) override {
    vector.ToUnifiedFormat(format);
    rejected.clear();
    const auto item_count = ListVector::GetListSize(vector);
    item_offsets.assign(item_count + 1, 0);
    items->Measure(ListVector::GetChild(vector), item_count,
                   item_offsets.data() + 1);
    for (idx_t item = 0; item < item_count; item++) {
      item_offsets[item + 1] += item_offsets[item];
    }
    const auto lists = format.GetData<list_entry_t>();
    const auto items_rejected = !items->rejected.empty();
    const idx_t branch = nullable ? 1 : 0;
    for (idx_t row = 0; row < count; row++) {
      const auto idx = format.sel->get_index(row);
      if (!format.validity.RowIsValid(idx)) {
        if (nullable) {
          sizes[row] += 1;
        } else {
          rejected.push_back(row);
        }
        continue;
      }
      const auto& list = lists[idx];
      idx_t size = branch + 1;
      if (list.length) {
        size += AvroLongSize(UnsafeNumericCast<int64_t>(list.length)) +
                ItemsSize(list);
        if (items_rejected && RejectedItem(list).IsValid()) {
          rejected.push_back(row);
        }
      }
      sizes[row] += size;
    }
  }

  void Write(idx_t begin, idx_t end, data_ptr_t* cursors,
             const const_data_ptr_t*) const override {
    const auto lists = format.GetData<list_entry_t>();
    idx_t run_first = 0;
    idx_t run_end = 0;
    item_cursors.clear();
    for (idx_t row = begin; row < end; row++) {
      auto& out = cursors[row - begin];
      const auto idx = format.sel->get_index(row);
      if (!format.validity.RowIsValid(idx)) {
        if (nullable) {
          *out++ = AVRO_NULL_BRANCH;
        }
        continue;
      }
      if (nullable) {
        *out++ = AVRO_VALUE_BRANCH;
      }
      const auto& list = lists[idx];
      if (list.length) {
        out += AvroWriteLong(UnsafeNumericCast<int64_t>(list.length), out);
        if (list.offset != run_end) {
          WriteItems(run_first, run_end);
          run_first = list.offset;
        }
        const auto base = item_offsets[list.offset];
        irs::containers::ReserveMore(item_cursors, list.length);
        for (idx_t item = list.offset; item < list.offset + list.length;
             item++) {
          item_cursors.push_back(out + (item_offsets[item] - base));
        }
        run_end = list.offset + list.length;
        out += ItemsSize(list);
      }
      *out++ = AVRO_ARRAY_END;
    }
    WriteItems(run_first, run_end);
  }

  const LogicalType& RejectedType(idx_t row) const override {
    const auto idx = format.sel->get_index(row);
    if (format.validity.RowIsValid(idx)) {
      auto item = RejectedItem(format.GetData<list_entry_t>()[idx]);
      if (item.IsValid()) {
        return items->RejectedType(item.GetIndex());
      }
    }
    return type;
  }

 private:
  idx_t ItemsSize(const list_entry_t& list) const {
    return item_offsets[list.offset + list.length] - item_offsets[list.offset];
  }

  void WriteItems(idx_t first, idx_t end) const {
    if (end > first) {
      items->Write(first, end, item_cursors.data(), nullptr);
    }
    item_cursors.clear();
  }

  optional_idx RejectedItem(const list_entry_t& list) const {
    auto& item_rows = items->rejected;
    auto item = absl::c_lower_bound(item_rows, list.offset);
    if (item == item_rows.end() || *item >= list.offset + list.length) {
      return optional_idx();
    }
    return optional_idx(*item);
  }

 private:
  std::unique_ptr<AvroColumnEncoder> items;
  std::vector<idx_t> item_offsets;
  mutable std::vector<data_ptr_t> item_cursors;
};

template<typename ENCODER>
std::unique_ptr<AvroColumnEncoder> MakeAvroEncoder(
  const AvroWriteSchema& schema) {
  return std::make_unique<ENCODER>(schema);
}

template<typename T>
using AvroLongEncoder = AvroValueEncoder<T, AvroLongOp<T>>;

template<typename T>
std::unique_ptr<AvroColumnEncoder> CreateAvroDecimalEncoder(
  const AvroWriteSchema& schema) {
  AvroDecimalOp<T> op{
    MinBytesRequiredForDecimal(DecimalType::GetWidth(schema.type))};
  return std::make_unique<AvroValueEncoder<T, AvroDecimalOp<T>>>(schema, op);
}

std::unique_ptr<AvroColumnEncoder> CreateAvroDecimalEncoder(
  const AvroWriteSchema& schema) {
  return irs::ResolveOr<DecimalTypes>(
    schema.type.InternalType(),
    [&]<typename T> { return CreateAvroDecimalEncoder<T>(schema); },
    [&] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported decimal physical type"));
    });
}

const AvroTypeInfo& AvroTypeOf(const LogicalType& type) {
  using BytesEncoder = AvroValueEncoder<string_t, AvroBytesOp>;
  static const AvroTypeInfo BOOLEAN{
    "boolean", nullptr, false,
    MakeAvroEncoder<AvroValueEncoder<bool, AvroBooleanOp>>};
  static const AvroTypeInfo INTEGER{"int", nullptr, false,
                                    MakeAvroEncoder<AvroLongEncoder<int32_t>>};
  static const AvroTypeInfo BIGINT{"long", nullptr, false,
                                   MakeAvroEncoder<AvroLongEncoder<int64_t>>};
  static const AvroTypeInfo FLOAT{
    "float", nullptr, false,
    MakeAvroEncoder<AvroValueEncoder<float, AvroFloatOp<float>>>};
  static const AvroTypeInfo DOUBLE{
    "double", nullptr, false,
    MakeAvroEncoder<AvroValueEncoder<double, AvroFloatOp<double>>>};
  static const AvroTypeInfo VARCHAR{"string", nullptr, false,
                                    MakeAvroEncoder<BytesEncoder>};
  static const AvroTypeInfo BLOB{"bytes", nullptr, false,
                                 MakeAvroEncoder<BytesEncoder>};
  static const AvroTypeInfo DATE{"int", "date", false,
                                 MakeAvroEncoder<AvroLongEncoder<date_t>>};
  static const AvroTypeInfo TIME{"long", "time-micros", false,
                                 MakeAvroEncoder<AvroLongEncoder<dtime_t>>};
  static const AvroTypeInfo TIMESTAMP{
    "long", "timestamp-micros", false,
    MakeAvroEncoder<AvroLongEncoder<timestamp_t>>};
  static const AvroTypeInfo TIMESTAMP_TZ{
    "long", "timestamp-micros", true,
    MakeAvroEncoder<AvroLongEncoder<timestamp_tz_t>>};
  static const AvroTypeInfo TIMESTAMP_NS{
    "long", "timestamp-nanos", false,
    MakeAvroEncoder<AvroLongEncoder<timestamp_ns_t>>};
  static const AvroTypeInfo TIMESTAMP_TZ_NS{
    "long", "timestamp-nanos", true,
    MakeAvroEncoder<AvroLongEncoder<timestamp_tz_ns_t>>};
  static const AvroTypeInfo TIMESTAMP_MS{
    "long", "timestamp-micros", false,
    MakeAvroEncoder<AvroLongEncoder<timestamp_ms_t>>};
  static const AvroTypeInfo UUID_TYPE{
    "fixed", "uuid", false,
    MakeAvroEncoder<AvroValueEncoder<hugeint_t, AvroUUIDOp>>};
  static const AvroTypeInfo DECIMAL{"fixed", "decimal", false,
                                    CreateAvroDecimalEncoder};
  static const AvroTypeInfo SQLNULL{"null", nullptr, false,
                                    MakeAvroEncoder<AvroNullEncoder>};
  static const AvroTypeInfo STRUCT{"record", nullptr, false,
                                   MakeAvroEncoder<AvroStructEncoder>};
  static const AvroTypeInfo LIST{"array", nullptr, false,
                                 MakeAvroEncoder<AvroListEncoder>};
  static const AvroTypeInfo MAP{"array", "map", false,
                                MakeAvroEncoder<AvroListEncoder>};
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return BOOLEAN;
    case LogicalTypeId::INTEGER:
      return INTEGER;
    case LogicalTypeId::BIGINT:
      return BIGINT;
    case LogicalTypeId::FLOAT:
      return FLOAT;
    case LogicalTypeId::DOUBLE:
      return DOUBLE;
    case LogicalTypeId::VARCHAR:
      return VARCHAR;
    case LogicalTypeId::BLOB:
      return BLOB;
    case LogicalTypeId::DATE:
      return DATE;
    case LogicalTypeId::TIME:
      return TIME;
    case LogicalTypeId::TIMESTAMP:
      return TIMESTAMP;
    case LogicalTypeId::TIMESTAMP_TZ:
      return TIMESTAMP_TZ;
    case LogicalTypeId::TIMESTAMP_NS:
      return TIMESTAMP_NS;
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return TIMESTAMP_TZ_NS;
    case LogicalTypeId::TIMESTAMP_MS:
      return TIMESTAMP_MS;
    case LogicalTypeId::UUID:
      return UUID_TYPE;
    case LogicalTypeId::DECIMAL:
      return DECIMAL;
    case LogicalTypeId::SQLNULL:
      return SQLNULL;
    case LogicalTypeId::STRUCT:
      return STRUCT;
    case LogicalTypeId::LIST:
      return LIST;
    case LogicalTypeId::MAP:
      return MAP;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Can't convert logical type '", type.ToString(),
                              "' to Avro type"));
  }
}

std::unique_ptr<AvroColumnEncoder> CreateAvroEncoder(
  const AvroWriteSchema& schema) {
  return AvroTypeOf(schema.type).encoder(schema);
}

class AvroCopyEncoder final : public CopyRowsEncoder {
 public:
  AvroCopyEncoder(Allocator& allocator, const WriteAvroBindData& bind_data)
    : bind_data(bind_data),
      block(allocator),
      compressor(bind_data.codec, bind_data.level) {
    irs::containers::ReserveMore(columns, bind_data.columns.size());
    for (auto& column : bind_data.columns) {
      columns.push_back(CreateAvroEncoder(column));
    }
  }

  void Encode(DataChunk& chunk, message::Buffer& out) final {
    const auto count = chunk.size();
    sizes.assign(count, 0);
    for (idx_t i = 0; i < columns.size(); i++) {
      columns[i]->Measure(chunk.data[i], count, sizes.data());
    }
    ThrowRejected();
    cursors.resize(count);
    limits.resize(count);
    for (idx_t begin = 0; begin < count;) {
      const auto start = block.GetPosition();
      idx_t end = begin;
      idx_t total = 0;
      while (end < count) {
        total += sizes[end++];
        if (start + total >= AVRO_BLOCK_SIZE) {
          break;
        }
      }
      auto data = block.Alloc(total + STRING_COPY_SLACK);
      block.SetPosition(start + total);
      for (idx_t row = begin; row < end; row++) {
        cursors[row - begin] = data;
        data += sizes[row];
        limits[row - begin] = data;
      }
      limits[end - begin - 1] = data + STRING_COPY_SLACK;
      for (auto& column : columns) {
        column->Write(begin, end, cursors.data(), limits.data());
      }
      block_rows += end - begin;
      if (block.GetPosition() >= AVRO_BLOCK_SIZE) {
        Finish(out);
      }
      begin = end;
    }
  }

  void Finish(message::Buffer& out) final {
    if (!block_rows) {
      return;
    }
    const auto size = block.GetPosition();
    const auto bound = compressor.MaxCompressedSize(size);
    const auto bound_varint = AvroLongSize(NumericCast<int64_t>(bound));
    message::Writer writer(out);
    writer.Write(AVRO_MAX_VARINT_SIZE + bound_varint + bound + AVRO_SYNC_SIZE,
                 [&](uint8_t* data) {
                   auto at =
                     AvroWriteLong(NumericCast<int64_t>(block_rows), data);
                   const auto body = data + at + bound_varint;
                   const auto length = compressor.Compress(
                     const_char_ptr_cast(block.GetData()), size, body, bound);
                   const auto length_varint =
                     AvroWriteLong(NumericCast<int64_t>(length), data + at);
                   at += length_varint;
                   if (length_varint != bound_varint) {
                     memmove(data + at, body, length);
                   }
                   at += length;
                   memcpy(data + at, bind_data.sync, AVRO_SYNC_SIZE);
                   return at + AVRO_SYNC_SIZE;
                 });
    writer.Commit(false);
    block.Rewind();
    block_rows = 0;
  }

 private:
  void ThrowRejected() const {
    optional_ptr<const AvroColumnEncoder> column;
    idx_t row = 0;
    for (auto& encoder : columns) {
      if (!encoder->rejected.empty() &&
          (!column || encoder->rejected[0] < row)) {
        column = encoder.get();
        row = encoder->rejected[0];
      }
    }
    if (column) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
        ERR_MSG("Cannot insert NULL to non-nullable field of type ",
                magic_enum::enum_name(column->RejectedType(row).id())));
    }
  }

 private:
  const WriteAvroBindData& bind_data;
  std::vector<std::unique_ptr<AvroColumnEncoder>> columns;
  std::vector<idx_t> sizes;
  std::vector<data_ptr_t> cursors;
  std::vector<const_data_ptr_t> limits;
  MemoryStream block;
  idx_t block_rows = 0;
  AvroCompressor compressor;
};

std::unique_ptr<CopyRowsEncoder> WriteAvroBindData::MakeEncoder(
  ClientContext& context) const {
  return std::make_unique<AvroCopyEncoder>(Allocator::Get(context), *this);
}

std::unique_ptr<FunctionData> WriteAvroBind(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types) {
  auto& options = input.info.options;
  auto user_metadata = ParseMetadata(options);
  JSONSchemaGenerator generator(names, sql_types);
  generator.ParseFieldIds(options);
  generator.ParseRootName(options);
  generator.ParseSanitizeFieldNames(options);
  auto root = generator.Generate();
  const auto compression =
    ParseCompressionOptions(options, AVRO_BLOCK_CODECS, std::nullopt, "Avro");
  VerifyFieldNames(root);
  auto json_schema = CreateJSONSchema(root);
  const auto codec = compression.block;
  const auto level = compression.level ? static_cast<int>(*compression.level)
                                       : BlockCompressor::DEFAULT_LEVEL;

  std::vector<AvroMetadataEntry> metadata;
  metadata.reserve(2 + user_metadata.size());
  metadata.push_back(
    AvroMetadataEntry{"avro.codec", std::string(AvroCodecName(codec))});
  metadata.push_back(AvroMetadataEntry{"avro.schema", std::move(json_schema)});
  for (auto& entry : user_metadata) {
    metadata.push_back(
      AvroMetadataEntry{std::move(entry.first), std::move(entry.second)});
  }
  return std::make_unique<WriteAvroBindData>(std::move(root.children),
                                             std::move(metadata), codec, level);
}

std::unique_ptr<FunctionData> ReadAvroCopyBind(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types) {
  auto info = input.info.Copy();
  TakeBlockCompressionOptions(info->options, AVRO_BLOCK_CODECS, "Avro");
  CopyFromFunctionBindInput read_input{*info, input.tf, input.relation,
                                       input.binder};
  return TableFunctionMultiFileWrapper::MultiFileBindCopyWith(
    context, read_input, expected_names, expected_types,
    ReadAvro::GetSingleFileFunction(), ReadAvro::GetMultiFileSettings());
}

void AvroListCopyOptions(ClientContext& context, CopyOptionsInput& input) {
  auto& copy_options = input.options;
  copy_options["compression"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_WRITE);
  copy_options["codec"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_WRITE);
  for (auto option : {"compression_level", "root_name", "field_ids",
                      "sanitize_field_names", "metadata"}) {
    copy_options[option] =
      CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
  }
  copy_options["utf8_validation"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);
  copy_options["filename"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_ONLY);
  copy_options["hive_types"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_ONLY);
  for (auto option :
       {"hive_partitioning", "union_by_name", "hive_types_autocast",
        "file_row_number", "allow_empty"}) {
    copy_options[option] =
      CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  }
}

}  // namespace

CopyFunction AvroCopyFunction::Create() {
  CopyFunction function("avro");
  function.extension = "avro";

  function.copy_options = AvroListCopyOptions;
  function.copy_from_bind = ReadAvroCopyBind;
  function.copy_from_function = *ReadAvro::GetFunctionSet().functions[0];

  function.copy_to_bind = WriteAvroBind;
  SetCopyRowsCallbacks(function);
  return function;
}

}  // namespace duckdb
