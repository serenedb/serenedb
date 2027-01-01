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

#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/union.hpp"

namespace duckdb {
namespace variant {
namespace {

class Source : public VariantRowSizes {
 public:
  virtual bool Emit(idx_t row, VariantBuilder& builder) = 0;
  virtual void EmitElements(list_entry_t rows, VariantBuilder& builder) = 0;
  virtual void Measure(idx_t row, VariantSize& size) const = 0;

  idx_t SizeOf(const idx_t row) const final {
    VariantSize size;
    Measure(row, size);
    return size.bytes;
  }

 protected:
  void MeasureAlone(const idx_t row, VariantSize& size) {
    Vector alone(LogicalType::VARIANT(), 1);
    VariantBuilder builder(alone);
    Emit(row, builder);
    size.bytes += builder.Row().byte_count;
  }
};

using source_t = std::unique_ptr<Source>;

source_t ReadColumn(Vector& column, JSONTreeParser& parser);

template<typename SOURCE>
class SourceOf : public Source {
 public:
  void EmitElements(const list_entry_t rows, VariantBuilder& builder) override {
    auto& source = static_cast<SOURCE&>(*this);
    const auto block = builder.BeginArray(rows.length);
    for (idx_t i = 0; i < rows.length; i++) {
      builder.BeginChild(block, i);
      if (source.SOURCE::Emit(rows.offset + i, builder)) {
        builder.EmitNull();
      }
    }
  }
};

class NullSource final : public SourceOf<NullSource> {
 public:
  bool Emit(idx_t, VariantBuilder&) final { return true; }
  void Measure(idx_t, VariantSize&) const final {}
};

template<typename T, VariantLogicalType TYPE_ID, typename PAYLOAD>
class ValueSource final : public SourceOf<ValueSource<T, TYPE_ID, PAYLOAD>> {
  static constexpr bool COPIES_BYTES = std::is_same_v<PAYLOAD, PlainPayload> &&
                                       !std::is_same_v<T, bool> &&
                                       !std::is_same_v<T, string_t>;

 public:
  ValueSource(const Vector& column, const PAYLOAD& payload) : payload(payload) {
    column.ToUnifiedFormat(format);
    values = format.GetData<T>();
  }

  bool Emit(const idx_t row, VariantBuilder& builder) final {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      return true;
    }
    builder.Emit(TypeOf(values[index]), values[index], payload);
    return false;
  }

  void EmitElements(const list_entry_t rows, VariantBuilder& builder) final {
    if constexpr (COPIES_BYTES) {
      if (!format.sel->IsSet() && !format.validity.CanHaveNull()) {
        builder.EmitArrayOf(TYPE_ID, values + rows.offset, rows.length);
        return;
      }
    }
    builder.BeginArrayOfPrimitives(rows.length);
    for (idx_t i = 0; i < rows.length; i++) {
      if (Emit(rows.offset + i, builder)) {
        builder.EmitNull();
      }
    }
  }

  void Measure(const idx_t row, VariantSize& size) const final {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      return;
    }
    if constexpr (std::is_same_v<PAYLOAD, EnumPayload>) {
      size.AddText(payload.values[values[index]]);
    } else if constexpr (std::is_same_v<T, string_t>) {
      size.AddText(values[index]);
    } else if constexpr (std::is_same_v<PAYLOAD, DecimalPayload>) {
      size.bytes += EncodingUtil::LEB128Size(payload.width) +
                    EncodingUtil::LEB128Size(payload.scale) + sizeof(T);
    } else if constexpr (!std::is_same_v<T, bool>) {
      size.bytes += sizeof(T);
    }
  }

 private:
  static VariantLogicalType TypeOf(const T& value) {
    if constexpr (std::is_same_v<T, bool>) {
      return value ? VariantLogicalType::BOOL_TRUE
                   : VariantLogicalType::BOOL_FALSE;
    } else {
      return TYPE_ID;
    }
  }

  UnifiedVectorFormat format;
  const T* values;
  const PAYLOAD payload;
};

template<bool HAS_KEYS>
class FieldsSource final : public SourceOf<FieldsSource<HAS_KEYS>> {
 public:
  FieldsSource(Vector& column, JSONTreeParser& parser)
    : type(column.GetType()) {
    column.ToUnifiedFormat(format);
    auto& children = StructVector::GetEntries(column);
    fields.reserve(children.size());
    for (auto& child : children) {
      fields.push_back(ReadColumn(child, parser));
    }
  }

  bool Emit(const idx_t row, VariantBuilder& builder) final {
    if (!format.validity.RowIsValid(format.sel->get_index(row))) {
      return true;
    }
    const auto block = Begin(builder);
    for (idx_t i = 0; i < fields.size(); i++) {
      builder.BeginChild(block, i);
      if (fields[i]->Emit(row, builder)) {
        builder.EmitNull();
      }
    }
    return false;
  }

  void Measure(const idx_t row, VariantSize& size) const final {
    if (!format.validity.RowIsValid(format.sel->get_index(row))) {
      return;
    }
    size.AddContainer(fields.size());
    for (const auto& field : fields) {
      field->Measure(row, size);
    }
  }

 private:
  idx_t Begin(VariantBuilder& builder) {
    if constexpr (HAS_KEYS) {
      if (keys.empty()) {
        keys.reserve(fields.size());
        for (const auto& [name, _] : StructType::GetChildTypes(type)) {
          keys.push_back(builder.KeyIndex(string_t(name.GetIdentifierName())));
        }
      }
      return builder.BeginObject(keys);
    } else {
      return builder.BeginArray(fields.size());
    }
  }

  const LogicalType& type;
  UnifiedVectorFormat format;
  std::vector<source_t> fields;
  std::vector<uint32_t> keys;
};

template<bool HAS_FIXED_SIZE>
class ElementsSource final : public SourceOf<ElementsSource<HAS_FIXED_SIZE>> {
 public:
  ElementsSource(const Vector& column, Vector& child, idx_t size,
                 JSONTreeParser& parser)
    : size(size), elements(ReadColumn(child, parser)) {
    column.ToUnifiedFormat(format);
  }

  bool Emit(const idx_t row, VariantBuilder& builder) final {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      return true;
    }
    elements->EmitElements(RowsOf(index), builder);
    return false;
  }

  void Measure(const idx_t row, VariantSize& size) const final {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      return;
    }
    const auto rows = RowsOf(index);
    size.AddContainer(rows.length);
    for (idx_t i = 0; i < rows.length; i++) {
      elements->Measure(rows.offset + i, size);
    }
  }

 private:
  list_entry_t RowsOf(const idx_t index) const {
    return HAS_FIXED_SIZE ? list_entry_t(index * size, size)
                          : format.GetData<list_entry_t>()[index];
  }

  UnifiedVectorFormat format;
  const idx_t size;
  const source_t elements;
};

class UnionSource final : public SourceOf<UnionSource> {
 public:
  UnionSource(Vector& column, JSONTreeParser& parser)
    : tags(UnionVector::GetTags(column).Values<union_tag_t>()) {
    const auto count = UnionType::GetMemberCount(column.GetType());
    members.reserve(count);
    for (idx_t i = 0; i < count; i++) {
      members.push_back(ReadColumn(UnionVector::GetMember(column, i), parser));
    }
  }

  bool Emit(const idx_t row, VariantBuilder& builder) final {
    const auto tag = tags[row];
    return !tag.IsValid() || members[tag.GetValue()]->Emit(row, builder);
  }

  void Measure(const idx_t row, VariantSize& size) const final {
    const auto tag = tags[row];
    if (tag.IsValid()) {
      members[tag.GetValue()]->Measure(row, size);
    }
  }

 private:
  const VectorIterator<union_tag_t> tags;
  std::vector<source_t> members;
};

class VariantSource final : public SourceOf<VariantSource> {
 public:
  explicit VariantSource(const Vector& column)
    : column(column), variants(column) {}

  bool Emit(const idx_t row, VariantBuilder& builder) final {
    const auto root = variants.Root(row);
    if (root.IsNull()) {
      return true;
    }
    emitter.Emit(root, builder);
    return false;
  }

  void Measure(const idx_t row, VariantSize& size) const final {
    VariantSource{column}.MeasureAlone(row, size);
  }

 private:
  const Vector& column;
  const VariantIterator variants;
  VariantEmitter<VariantNode> emitter;
};

class JSONSource final : public SourceOf<JSONSource> {
 public:
  JSONSource(const Vector& column, JSONTreeParser& parser)
    : column(column), parser(parser) {
    column.ToUnifiedFormat(format);
    texts = format.GetData<string_t>();
  }

  bool Emit(const idx_t row, VariantBuilder& builder) final {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      return true;
    }
    JSONParseError error;
    const auto& text = texts[index];
    const auto* root =
      parser.ParseBorrowed(text.GetData(), text.GetSize(), error);
    if (!root || root->type == JSONValueType::JSON_NULL) {
      return true;
    }
    EmitTree(*root, text.GetSize(), builder);
    return false;
  }

  void Measure(const idx_t row, VariantSize& size) const final {
    JSONTreeParser other(JSON_TYPE_READ_FLAGS);
    JSONSource{column, other}.MeasureAlone(row, size);
  }

 private:
  static constexpr idx_t MAX_NODE_SIZE = 2 * VariantRow::MAX_COUNT_SIZE;

  struct Level {
    idx_t members = 0;
    idx_t child = 0;
    idx_t slot = 0;
    idx_t value = 0;
    idx_t object = 0;
    idx_t repeated = 0;
  };

  struct Member {
    idx_t object = 0;
    idx_t child = 0;
  };

  void EmitTree(const JSONNode& root, idx_t text_size,
                VariantBuilder& builder) {
    const auto* node = &root;
    const auto* const end = root.Next();
    const auto count = static_cast<idx_t>(end - node);
    builder.Reserve(count, count, count, text_size + count * MAX_NODE_SIZE);
    auto row = builder.Row();
    Level level;
    while (true) {
      switch (node->type) {
        case JSONValueType::JSON_NULL:
          row.AddValue(VariantLogicalType::VARIANT_NULL);
          break;
        case JSONValueType::BOOLEAN:
          row.AddValue(node->boolean ? VariantLogicalType::BOOL_TRUE
                                     : VariantLogicalType::BOOL_FALSE);
          break;
        case JSONValueType::UNSIGNED_INTEGER:
          row.AddValue(VariantLogicalType::UINT64);
          row.AddPayload(node->unsigned_integer);
          break;
        case JSONValueType::SIGNED_INTEGER:
          row.AddValue(VariantLogicalType::INT64);
          row.AddPayload(node->signed_integer);
          break;
        case JSONValueType::DOUBLE:
        case JSONValueType::RAW:
          row.AddValue(VariantLogicalType::DOUBLE);
          row.AddPayload(node->GetNumber());
          break;
        case JSONValueType::STRING: {
          const auto needed =
            node->size + static_cast<idx_t>(end - node) * MAX_NODE_SIZE;
          if (needed > row.byte_room - row.byte_count) [[unlikely]] {
            builder.Row() = row;
            builder.Reserve(0, 0, 0, needed);
            row = builder.Row();
          }
          row.AddValue(VariantLogicalType::VARCHAR);
          row.AddPayload(node->GetString());
          break;
        }
        case JSONValueType::ARRAY:
          levels.push_back(level);
          level = {
            .members = node->size,
            .child = row.AddContainer(VariantLogicalType::ARRAY, node->size)};
          builder.HaveNoKeys(level.child, level.members);
          break;
        case JSONValueType::OBJECT:
          levels.push_back(level);
          level = {.members = node->size,
                   .slot = row.key_count,
                   .value = row.value_count,
                   .object = ++objects};
          level.child =
            row.AddContainer(VariantLogicalType::OBJECT, node->size);
          row.key_count += node->size;
          break;
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("Unknown JSON value type in a cast to VARIANT"));
      }
      ++node;
      while (level.members == 0) {
        if (levels.empty()) {
          builder.Row() = row;
          return;
        }
        if (level.repeated != 0) [[unlikely]] {
          LeaveOutRepeated(level, row);
        }
        level = levels.back();
        levels.pop_back();
      }
      --level.members;
      auto child = level.child;
      if (level.object == 0) {
        ++level.child;
      } else {
        const auto key = builder.KeyIndex(string_t(node->GetString()));
        ++node;
        if (key >= members.size()) [[unlikely]] {
          members.resize(key + 1);
        }
        auto& member = members[key];
        if (member.object == level.object) [[unlikely]] {
          child = member.child;
          ++level.repeated;
        } else {
          member = {level.object, child};
          row.child_keys[child] = static_cast<uint32_t>(level.slot);
          row.key_slots[level.slot] = key;
          ++level.slot;
          ++level.child;
        }
      }
      row.child_values[child] = static_cast<uint32_t>(row.value_count);
    }
  }

  static void LeaveOutRepeated(const Level& object, VariantRow& row) {
    const auto first = row.child_keys[object.child - 1];
    std::fill_n(row.child_keys + object.child, object.repeated, first);
    std::fill_n(row.child_values + object.child, object.repeated,
                static_cast<uint32_t>(object.value));
    std::fill_n(row.key_slots + object.slot, object.repeated,
                row.key_slots[first]);

    auto* const count = row.bytes + row.byte_offsets[object.value];
    uint32_t size;
    const auto width = EncodingUtil::DecodeUnsignedLEB128(count, size);
    size -= static_cast<uint32_t>(object.repeated);
    for (idx_t i = 0; i < width; i++) {
      const uint32_t more = i + 1 < width ? 0x80 : 0;
      count[i] = static_cast<uint8_t>(((size >> (7 * i)) & 0x7F) | more);
    }
  }

  const Vector& column;
  JSONTreeParser& parser;
  UnifiedVectorFormat format;
  const string_t* texts;
  std::vector<Level> levels;
  std::vector<Member> members;
  idx_t objects = 0;
};

source_t ReadValues(Vector& column) {
  const auto& type = column.GetType();
  return irs::ResolveOr<FixedVariantTypes::Join<TextVariantTypes>>(
    VariantTypes::FromSQL(type.id()),
    [&]<typename T, VariantLogicalType TYPE_ID> -> source_t {
      return std::make_unique<ValueSource<T, TYPE_ID, PlainPayload>>(
        column, PlainPayload{});
    },
    [&] -> source_t {
      switch (type.id()) {
        case LogicalTypeId::SQLNULL:
          return std::make_unique<NullSource>();
        case LogicalTypeId::BOOLEAN:
          return std::make_unique<
            ValueSource<bool, VariantLogicalType::BOOL_TRUE, PlainPayload>>(
            column, PlainPayload{});
        case LogicalTypeId::CHAR:
          return std::make_unique<
            ValueSource<string_t, VariantLogicalType::VARCHAR, PlainPayload>>(
            column, PlainPayload{});
        case LogicalTypeId::DECIMAL:
          return irs::Resolve<DecimalTypes>(
            type.InternalType(), [&]<typename T> -> source_t {
              return std::make_unique<
                ValueSource<T, VariantLogicalType::DECIMAL, DecimalPayload>>(
                column, DecimalPayload{DecimalType::GetWidth(type),
                                       DecimalType::GetScale(type)});
            });
        case LogicalTypeId::ENUM: {
          const auto& names = EnumType::GetValuesInsertOrder(type);
          return irs::Resolve<EnumTypes>(
            type.InternalType(), [&]<typename T> -> source_t {
              return std::make_unique<
                ValueSource<T, VariantLogicalType::VARCHAR, EnumPayload>>(
                column, EnumPayload{FlatVector::GetData<string_t>(names)});
            });
        }
        case LogicalTypeId::TYPE:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("Cannot convert TYPE to VARIANT"));
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("Invalid LogicalType (", magic_enum::enum_name(type.id()),
                    ") in a cast to VARIANT"));
      }
    });
}

source_t ReadColumn(Vector& column, JSONTreeParser& parser) {
  const auto& type = column.GetType();
  switch (type.id()) {
    case LogicalTypeId::MAP:
    case LogicalTypeId::LIST:
      return std::make_unique<ElementsSource<false>>(
        column, ListVector::GetChildMutable(column), 0, parser);
    case LogicalTypeId::ARRAY:
      return std::make_unique<ElementsSource<true>>(
        column, ArrayVector::GetChildMutable(column), ArrayType::GetSize(type),
        parser);
    case LogicalTypeId::STRUCT:
      return std::make_unique<FieldsSource<true>>(column, parser);
    case LogicalTypeId::TUPLE:
      return std::make_unique<FieldsSource<false>>(column, parser);
    case LogicalTypeId::UNION:
      return std::make_unique<UnionSource>(column, parser);
    case LogicalTypeId::VARIANT:
      return std::make_unique<VariantSource>(column);
    default:
      if (type.IsJSONType()) {
        return std::make_unique<JSONSource>(column, parser);
      }
      return ReadValues(column);
  }
}

struct VariantCastData : BoundCastData {
  explicit VariantCastData(const LogicalType& source_type_p)
    : shredded_type(VariantUtils::ShreddedType(source_type_p)) {}

  LogicalType shredded_type;

  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<VariantCastData>(*this);
  }
};

struct VariantLocalData : FunctionLocalState {
  VariantLocalData(const LogicalType& shredded_type, Allocator& allocator)
    : parser(JSON_TYPE_READ_FLAGS, allocator) {
    Initialize(shredded_type, STANDARD_VECTOR_SIZE);
  }

  JSONTreeParser parser;

  void Initialize(const LogicalType& shredded_type, idx_t new_capacity) {
    capacity = new_capacity;
    shredded_vector = std::make_unique<Vector>(shredded_type, capacity);
    auto& top_shredded = StructVector::GetEntries(*shredded_vector);
    // NULL out everything in the unshredded part
    ConstantVector::SetNull(top_shredded[0], count_t(new_capacity));
  }

  Vector& GetShreddedVector(idx_t req_capacity) {
    if (req_capacity <= capacity) {
      return *shredded_vector;
    }
    Initialize(shredded_vector->GetType(), req_capacity);
    return *shredded_vector;
  }

 private:
  idx_t capacity;
  std::unique_ptr<Vector> shredded_vector;
};

std::unique_ptr<FunctionLocalState> CastToVariantLocalState(
  CastLocalStateParameters& parameters) {
  auto& cast_data = downCast<VariantCastData>(*parameters.cast_data);
  auto& allocator = parameters.context
                      ? BufferAllocator::Get(*parameters.context)
                      : Allocator::DefaultAllocator();
  return std::make_unique<VariantLocalData>(cast_data.shredded_type, allocator);
}

bool SupportsShreddedCast(const LogicalType& type) {
  return !TypeVisitor::Contains(type, [](const LogicalType& part) {
    return part.id() == LogicalTypeId::STRUCT
             ? StructType::GetChildTypes(part).empty()
             : !VariantUtils::VariantSupportsType(part);
  });
}

void ShreddedVectorReference(const Vector& source, Vector& result,
                             idx_t count) {
  if (source.GetType().id() == LogicalTypeId::STRUCT) {
    // source is "{<children>}", target is "{typed value STRUCT(<children>)}"
    // go into the "typed_value"
    auto& typed_value = StructVector::GetEntries(result)[0];
    // copy over the validity
    FlatVector::CopyValidity(result, source, count);
    FlatVector::CopyValidity(typed_value, source, count);
    // now recurse into the children of both
    auto& source_entries = StructVector::GetEntries(source);
    auto& target_entries = StructVector::GetEntries(typed_value);
    for (idx_t child_idx = 0; child_idx < source_entries.size(); child_idx++) {
      ShreddedVectorReference(source_entries[child_idx],
                              target_entries[child_idx], count);
    }
    return;
  }
  // for primitive types we can directly reference the input
  result.Reinterpret(source);
}

bool TryToShreddedCast(Vector& source, Vector& result, idx_t count,
                       CastParameters& parameters) {
  if (!SupportsShreddedCast(source.GetType())) {
    return false;
  }
  auto& local_data = downCast<VariantLocalData>(*parameters.local_state);
  auto& shredded_vector = local_data.GetShreddedVector(count);
  // emit a shredded vector that references the source directly
  auto& top_shredded = StructVector::GetEntries(shredded_vector);
  auto& shredded_child = top_shredded[1];
  ShreddedVectorReference(source, shredded_child, count);
  FlatVector::SetSize(shredded_vector, count_t(count));
  result.Shred(shredded_vector, count);
  return true;
}

bool CastToVARIANT(Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters) {
  if (count == 0 || TryToShreddedCast(source, result, count, parameters)) {
    return true;
  }
  auto& local_data = downCast<VariantLocalData>(*parameters.local_state);
  const auto column = ReadColumn(source, local_data.parser);
  BuildVariant(*column, count, result, column.get());
  return true;
}

}  // namespace
}  // namespace variant

BoundCastInfo DefaultCasts::ImplicitToVariantCast(BindCastInput& input,
                                                  const LogicalType& source,
                                                  const LogicalType& target) {
  return BoundCastInfo(variant::CastToVARIANT,
                       std::make_unique<variant::VariantCastData>(source),
                       variant::CastToVariantLocalState);
}

}  // namespace duckdb
