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
#include "iresearch/utils/containers/row_keys.hpp"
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

class Source {
 public:
  virtual ~Source() = default;

  virtual bool Emit(idx_t row, VariantBuilder& builder) = 0;
  virtual void EmitElements(list_entry_t rows, VariantBuilder& builder) = 0;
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
    SourceOf<ValueSource>::EmitElements(rows, builder);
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
    const auto block = HAS_KEYS ? builder.BeginObject(fields.size())
                                : builder.BeginArray(fields.size());
    if constexpr (HAS_KEYS) {
      const auto& names = StructType::GetChildTypes(type);
      for (idx_t i = 0; i < fields.size(); i++) {
        builder.SetKey(block, i, string_t(names[i].first.GetIdentifierName()));
      }
    }
    for (idx_t i = 0; i < fields.size(); i++) {
      builder.BeginChild(block, i);
      if (fields[i]->Emit(row, builder)) {
        builder.EmitNull();
      }
    }
    return false;
  }

 private:
  const LogicalType& type;
  UnifiedVectorFormat format;
  std::vector<source_t> fields;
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
    elements->EmitElements(HAS_FIXED_SIZE
                             ? list_entry_t(index * size, size)
                             : format.GetData<list_entry_t>()[index],
                           builder);
    return false;
  }

 private:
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

 private:
  const VectorIterator<union_tag_t> tags;
  std::vector<source_t> members;
};

class VariantSource final : public SourceOf<VariantSource> {
 public:
  explicit VariantSource(const Vector& column) : variants(column) {}

  bool Emit(const idx_t row, VariantBuilder& builder) final {
    const auto root = variants.Root(row);
    if (root.IsNull()) {
      return true;
    }
    emitter.Emit(root, builder);
    return false;
  }

 private:
  const VariantIterator variants;
  VariantEmitter<VariantNode> emitter;
};

class JSONSource final : public SourceOf<JSONSource> {
 public:
  JSONSource(const Vector& column, JSONTreeParser& parser) : parser(parser) {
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
    std::swap(last_objects, objects);
    objects.clear();
    Begin(*root, builder);
    while (!containers.empty()) {
      auto& container = containers.back();
      if (container.index == container.count) {
        members.resize(members.size() - container.members);
        containers.pop_back();
        continue;
      }
      const auto i = container.index++;
      builder.BeginChild(container.block, i);
      const auto* value =
        container.members != 0
          ? members[members.size() - container.members + i].value
          : container.next + container.is_object;
      container.next = value->Next();
      Begin(*value, builder);
    }
    return false;
  }

 private:
  struct Member {
    string_t key;
    const JSONNode* value;
  };

  struct Object {
    idx_t slots;
    uint32_t count;
  };

  struct Container {
    const JSONNode* next;
    idx_t block;
    uint32_t count;
    uint32_t index;
    uint32_t members;
    bool is_object;
  };

  bool HasKeysOf(const JSONNode& object, const Object& last,
                 const VariantBuilder& builder) const {
    if (last.count != object.size) {
      return false;
    }
    const auto* slot = builder.key_slots.data() + last.slots;
    for (const auto& key : object.Keys()) {
      if (builder.keys[*slot++].AsView() != key.GetString()) {
        return false;
      }
    }
    return true;
  }

  void AddMembers(const JSONNode& object) {
    const auto begin = members.size();
    numbers.Start(object.size);
    for (const auto& key : object.Keys()) {
      const Member member{string_t(key.GetString()), &key + 1};
      const auto position =
        begin + numbers.NumberOf(
                  member.key, members.size() - begin,
                  [&](size_t number) { return members[begin + number].key; });
      if (position == members.size()) {
        members.push_back(member);
      } else {
        members[position].value = member.value;
      }
    }
  }

  void BeginObject(const JSONNode& object, VariantBuilder& builder) {
    const auto slots = builder.key_slots.size();
    const auto number = objects.size();
    if (number < last_objects.size() &&
        HasKeysOf(object, last_objects[number], builder)) {
      const auto block = builder.BeginObject(object.size);
      std::copy_n(builder.key_slots.data() + last_objects[number].slots,
                  object.size, builder.key_slots.data() + slots);
      objects.push_back({slots, object.size});
      containers.push_back({object.First(), block, object.size, 0, 0, true});
      return;
    }
    const auto begin = members.size();
    AddMembers(object);
    const auto count = static_cast<uint32_t>(members.size() - begin);
    const auto block = builder.BeginObject(count);
    for (uint32_t i = 0; i < count; i++) {
      builder.SetKey(block, i, members[begin + i].key);
    }
    const bool is_distinct = count == object.size;
    if (is_distinct) {
      members.resize(begin);
    }
    objects.push_back({slots, is_distinct ? count : REPEATS_KEYS});
    containers.push_back(
      {object.First(), block, count, 0, is_distinct ? 0 : count, true});
  }

  void Begin(const JSONNode& node, VariantBuilder& builder) {
    switch (node.type) {
      case JSONValueType::JSON_NULL:
        builder.EmitNull();
        break;
      case JSONValueType::ARRAY:
        containers.push_back({node.First(), builder.BeginArray(node.size),
                              node.size, 0, 0, false});
        break;
      case JSONValueType::OBJECT:
        BeginObject(node, builder);
        break;
      case JSONValueType::STRING:
        builder.Emit(VariantLogicalType::VARCHAR, node.GetString());
        break;
      case JSONValueType::BOOLEAN:
        builder.EmitBool(node.boolean);
        break;
      case JSONValueType::UNSIGNED_INTEGER:
        builder.Emit(VariantLogicalType::UINT64, node.unsigned_integer);
        break;
      case JSONValueType::SIGNED_INTEGER:
        builder.Emit(VariantLogicalType::INT64, node.signed_integer);
        break;
      case JSONValueType::DOUBLE:
      case JSONValueType::RAW:
        builder.Emit(VariantLogicalType::DOUBLE, node.GetNumber());
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Unknown JSON value type in a cast to VARIANT"));
    }
  }

  static constexpr uint32_t REPEATS_KEYS = std::numeric_limits<uint32_t>::max();

  JSONTreeParser& parser;
  UnifiedVectorFormat format;
  const string_t* texts;
  std::vector<Container> containers;
  std::vector<Member> members;
  std::vector<Object> objects;
  std::vector<Object> last_objects;
  irs::containers::RowKeys<string_t> numbers;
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
  BuildVariant(*column, count, result);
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
