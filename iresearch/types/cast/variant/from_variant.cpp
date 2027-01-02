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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/variant/json_writer.hpp"
#include "iresearch/types/cast/variant/leaves.hpp"
#include "iresearch/types/cast/variant/text_writer.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/variant.hpp"

namespace duckdb {
namespace {

struct FromVariantCastData final : BoundCastData {
  explicit FromVariantCastData(optional_ptr<ClientContext> client)
    : client{client} {}

  std::unique_ptr<BoundCastData> Copy() const final {
    return std::make_unique<FromVariantCastData>(client);
  }

  optional_ptr<ClientContext> client;
};

struct OtherValues {
  struct Run {
    uint32_t group;
    uint32_t index;
    uint32_t position;
    uint32_t count;
  };

  IRS_FORCE_INLINE void Add(VariantLeaves::Place place, uint32_t position,
                            uint32_t count = 1) {
    if (!runs.empty()) {
      auto& last = runs.back();
      if (last.group == place.group && last.index + last.count == place.index &&
          last.position + last.count == position) {
        last.count += count;
        return;
      }
    }
    runs.push_back({place.group, place.index, position, count});
  }

  VariantLeaves leaves;
  irs::TrackedVector<Run> runs;
  std::optional<VariantTextWriter> texts;
};

template<typename Node>
class InRegisters {
 public:
  explicit InRegisters(const Node&) {}

  const auto& Load(const auto& node) const { return node; }
  const auto& Store(const auto& node) const { return node; }
};

template<>
class InRegisters<PlainVariantNode> {
 public:
  explicit InRegisters(PlainVariantNode any)
    : _source{any.Variants()}, _variants{_source} {}

  IRS_FORCE_INLINE auto Load(const auto& node) const {
    return node.In(_variants);
  }
  IRS_FORCE_INLINE auto Store(const auto& node) const {
    return node.In(_source);
  }

 private:
  const UnifiedVariantVectorData& _source;
  const UnifiedVariantVectorData _variants;
};

void CollectTexts(const Vector& vector, std::vector<const Vector*>& texts) {
  switch (vector.GetType().InternalType()) {
    case PhysicalType::VARCHAR:
      texts.push_back(&vector);
      break;
    case PhysicalType::LIST:
      CollectTexts(ListVector::GetChild(vector), texts);
      break;
    case PhysicalType::STRUCT:
      for (const auto& child : StructVector::GetEntries(vector)) {
        CollectTexts(child, texts);
      }
      break;
    default:
      break;
  }
}

std::string DescribeValue(const LogicalType& type, VariantLogicalType found,
                          std::string_view text) {
  const auto expected = [&] {
    switch (type.id()) {
      case LogicalTypeId::STRUCT:
        return VariantLogicalType::OBJECT;
      case LogicalTypeId::LIST:
      case LogicalTypeId::MAP:
      case LogicalTypeId::ARRAY:
      case LogicalTypeId::TUPLE:
        return VariantLogicalType::ARRAY;
      default:
        return found;
    }
  }();
  if (expected != found) {
    return absl::StrCat("Expected to find VARIANT(",
                        magic_enum::enum_name(expected), "), found VARIANT(",
                        magic_enum::enum_name(found),
                        ") instead, can't convert");
  }
  return absl::StrCat("Can't convert VARIANT(", magic_enum::enum_name(found),
                      ") value '", text, "'");
}

template<typename Node>
class FromVariantCast {
 public:
  struct Item {
    Node node;
    uint32_t position;
  };
  using Items = std::span<const Item>;

  FromVariantCast(const Vector& variants, const LogicalType& target,
                  optional_ptr<ClientContext> client,
                  CastParameters& parameters)
    : _target{target},
      _client{client},
      _parameters{parameters},
      _json_writer{client} {
    if (variants.GetVectorType() == VectorType::SHREDDED_VECTOR) {
      _texts.push_back(
        &VariantVector::GetData(ShreddedVector::GetUnshreddedVector(variants)));
      CollectTexts(ShreddedVector::GetShreddedVector(variants), _texts);
    } else {
      _texts.push_back(&VariantVector::GetData(variants));
    }
  }

  void Convert(Vector& result, idx_t count, Items items,
               ValidityMask& converted) {
    const auto& type = result.GetType();
    if (type.IsJSONType()) {
      return ConvertToJson(result, items, converted);
    }
    const auto read_as = [&]<typename T>(auto&& read) IRS_FORCE_INLINE {
      ConvertValues<T>(result, items, converted, read);
    };
    switch (type.id()) {
      case LogicalTypeId::STRUCT:
        return ConvertToStruct(result, count, items, converted);
      case LogicalTypeId::TUPLE:
        return ConvertToTuple(result, count, items, converted);
      case LogicalTypeId::LIST:
      case LogicalTypeId::MAP:
      case LogicalTypeId::ARRAY:
        return ConvertToList(result, count, items, converted);
      case LogicalTypeId::VARIANT:
        return ConvertToVariant(result, count, items);
      case LogicalTypeId::BOOLEAN:
        return read_as.template operator()<bool>(
          [](const Node&, const Node&, VariantLogicalType type_id, bool& value)
            IRS_FORCE_INLINE {
              value = type_id == VariantLogicalType::BOOL_TRUE;
              return value || type_id == VariantLogicalType::BOOL_FALSE;
            });
      case LogicalTypeId::DECIMAL: {
        uint8_t width;
        uint8_t scale;
        type.GetDecimalProperties(width, scale);
        return irs::Resolve<DecimalTypes>(
          type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
            read_as.template operator()<T>([&](const Node&, const Node& stored,
                                               VariantLogicalType type_id,
                                               T& value) IRS_FORCE_INLINE {
              if (type_id != VariantLogicalType::DECIMAL) {
                return false;
              }
              const auto decimal = stored.GetDecimal();
              if (decimal.width != width || decimal.scale != scale) {
                return false;
              }
              value = decimal.template GetValue<T>();
              return true;
            });
          });
      }
      default:
        return irs::ResolveOr<FixedVariantTypes::Join<TextVariantTypes>>(
          VariantTypes::FromSQL(type.id()),
          [&]<typename T, VariantLogicalType TypeId> IRS_FORCE_INLINE {
            read_as.template operator()<T>(
              [](const Node& node, const Node& stored,
                 VariantLogicalType type_id, T& value) IRS_FORCE_INLINE {
                if (type_id != TypeId) {
                  return false;
                }
                if constexpr (std::is_same_v<T, string_t>) {
                  value = stored.GetString();
                } else {
                  value = node.template GetData<T>();
                }
                return true;
              });
          },
          [&] {
            OtherValues others;
            for (const auto& item : items) {
              AddOther(result, item, item.node.GetTypeId(), others, converted);
            }
            ConvertOthers(result, others, converted);
          });
    }
  }

  Vector ConvertColumn(Vector& values, const LogicalType& type, idx_t count,
                       ValidityMask& converted) {
    auto [result, all_converted] =
      VariantLeaves::CastTo(values, count, type, _client);
    if (!all_converted) {
      const auto valid = values.Validity();
      const auto& result_valid = FlatVector::Validity(result);
      for (idx_t row = 0; row < count; ++row) {
        if (!result_valid.RowIsValid(row) && valid.IsValid(row)) {
          FailValue(result, row, converted, values.GetValue(row));
        }
      }
    }
    return std::move(result);
  }

  template<typename Reason>
  void Fail(Vector& result, idx_t position, ValidityMask& converted,
            Reason&& reason) {
    if (!_has_failed) {
      _has_failed = true;
      auto error = absl::StrCat(reason(), " to '", _target.ToString(), "'");
      if (!_parameters.error_message) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(error));
      }
      *_parameters.error_message = std::move(error);
    }
    FailWithPart(result, position, converted);
  }

 private:
  static constexpr idx_t kNone = DConstants::INVALID_INDEX;

  struct ObjectRow {
    typename Node::Object object;
    uint32_t position;
  };

  struct ArrayRow {
    typename Node::Array array;
    idx_t first;
    uint32_t position;
  };

  template<typename T, typename Read>
  void ConvertValues(Vector& result, Items items, ValidityMask& converted,
                     Read&& read) {
    if (items.empty()) {
      return;
    }
    auto* const data = FlatVector::GetDataMutable<T>(result);
    const InRegisters<Node> local{items[0].node};
    OtherValues others;
    idx_t longest = 0;
    for (const auto& item : items) {
      const auto& node = local.Load(item.node);
      const auto type_id = node.GetTypeId();
      auto& value = data[item.position];
      if (!read(node, item.node, type_id, value)) {
        AddOther(result, item, type_id, others, converted);
      } else if constexpr (std::is_same_v<T, string_t>) {
        longest = std::max<idx_t>(longest, value.GetSize());
      }
    }
    if (longest > string_t::INLINE_LENGTH) {
      for (const auto* texts : _texts) {
        StringVector::AddHeapReference(result, *texts);
      }
    }
    ConvertOthers(result, others, converted);
  }

  void ConvertToJson(Vector& result, Items items, ValidityMask& converted) {
    auto* const data = FlatVector::GetDataMutable<string_t>(result);
    auto& heap = StringVector::GetStringHeap(result);
    std::string error;
    for (const auto& [node, position] : items) {
      if (const auto json =
            _json_writer.Write(VariantNode{node}, heap, error)) {
        data[position] = *json;
      } else {
        Fail(result, position, converted, [&] { return error; });
      }
    }
  }

  void ConvertToVariant(Vector& result, idx_t count, Items items) {
    struct Source {
      bool Emit(idx_t row, VariantBuilder& builder) {
        if (items.empty() || items.front().position != row) {
          return true;
        }
        const auto& node = items.front().node;
        items = items.subspan(1);
        if (node.GetTypeId() == VariantLogicalType::VARIANT_NULL) {
          return true;
        }
        emitter.Emit(node, builder);
        return false;
      }

      Items items;
      VariantEmitter<Node> emitter;
    } source{items};
    BuildVariant(source, count, result);
  }

  void ConvertToStruct(Vector& result, idx_t count, Items items,
                       ValidityMask& converted) {
    auto& children = StructVector::GetEntries(result);
    if (items.empty()) {
      for (auto& child : children) {
        Convert(child, count, items, converted);
      }
      return;
    }
    const InRegisters<Node> local{items[0].node};
    OtherValues others;
    irs::ScratchVector<ObjectRow> objects(items.size());
    auto* last_row = objects.data();
    for (const auto& item : items) {
      const auto& node = local.Load(item.node);
      const auto type_id = node.GetTypeId();
      if (type_id == VariantLogicalType::OBJECT) [[likely]] {
        *last_row++ = {local.Store(typename Node::Object{node}), item.position};
      } else {
        AddOther(result, item, type_id, others, converted);
      }
    }
    const std::span<const ObjectRow> rows{objects.data(), last_row};

    const auto& fields = StructType::GetChildTypes(result.GetType());
    std::vector<string_t> names;
    names.reserve(fields.size());
    for (const auto& [name, _] : fields) {
      names.emplace_back(name.GetIdentifierName());
    }
    irs::ScratchVector<Item> values(rows.size());
    irs::TrackedVector<size_t> missing;
    for (size_t field = 0; field < names.size(); ++field) {
      const auto name = names[field];
      auto* end = values.data();
      idx_t found = 0;
      for (const auto& row : rows) {
        const auto& object = local.Load(row.object);
        if (found >= object.size() || object.Key(found) != name ||
            object.IsMissing(found)) [[unlikely]] {
          const auto other = FindField(row.object, names, field);
          if (other == kNone) {
            FlatVector::SetNull(children[field], row.position, true);
            missing.resize(rows.size());
            ++missing[&row - rows.data()];
            continue;
          }
          found = other;
        }
        *end++ = {local.Store(object.Value(found)), row.position};
      }
      Convert(children[field], count, {values.data(), end}, converted);
    }
    for (size_t row = 0; row < missing.size(); ++row) {
      if (missing[row] == names.size()) {
        Fail(result, rows[row].position, converted,
             [&] { return DescribeMissing(rows[row].object, names[0]); });
      }
    }
    ConvertOthers(result, others, converted);
    FailWithFields(result, items, converted);
  }

  IRS_NO_INLINE static idx_t FindField(const typename Node::Object& object,
                                       std::span<const string_t> names,
                                       size_t field) {
    const auto name = names[field];
    const auto size = object.size();
    for (idx_t position = 0; position < size; ++position) {
      if (object.Key(position) == name && !object.IsMissing(position)) {
        return position;
      }
    }
    idx_t other = 0;
    while (other < size &&
           !absl::EqualsIgnoreCase(object.Key(other).AsView(), name.AsView())) {
      ++other;
    }
    if (other == size) {
      return kNone;
    }
    irs::TrackedVector<string_t> keys;
    irs::TrackedVector<idx_t> positions;
    keys.reserve(size);
    positions.reserve(size);
    for (idx_t position = 0; position < size; ++position) {
      if (!object.IsMissing(position)) {
        keys.push_back(object.Key(position));
        positions.push_back(position);
      }
    }
    const auto views = [](std::span<const string_t> texts) {
      irs::TrackedVector<std::string_view> views;
      views.reserve(texts.size());
      for (const auto& text : texts) {
        views.push_back(text.AsView());
      }
      return views;
    };
    const auto fields = MatchNames(views(keys), views(names));
    const auto match = absl::c_find(fields, field);
    return match == fields.end() ? kNone : positions[match - fields.begin()];
  }

  void ConvertToTuple(Vector& result, idx_t count, Items items,
                      ValidityMask& converted) {
    auto& children = StructVector::GetEntries(result);
    const auto size = children.size();
    OtherValues others;
    irs::TrackedVector<Node> values;
    irs::TrackedVector<uint32_t> positions;
    values.reserve(items.size() * size);
    positions.reserve(items.size());
    for (const auto& item : items) {
      const auto type_id = item.node.GetTypeId();
      if (type_id == VariantLogicalType::ARRAY) {
        const typename Node::Array array{item.node};
        if (array.size() < size) {
          Fail(result, item.position, converted, [&] {
            return absl::StrCat("VARIANT(ARRAY) is missing element at index ",
                                array.size(), ", can't convert to TUPLE");
          });
          continue;
        }
        for (idx_t i = 0; i < size; ++i) {
          values.push_back(array[i]);
        }
      } else if (type_id == VariantLogicalType::OBJECT) {
        const typename Node::Object object{item.node};
        const auto keys = _key_sorter.Sort(object, 0);
        if (keys.size() != size) {
          FailOther(result, item, type_id, converted);
          continue;
        }
        for (const auto& key : keys) {
          values.push_back(object.Value(key.position));
        }
      } else {
        AddOther(result, item, type_id, others, converted);
        continue;
      }
      positions.push_back(item.position);
    }
    irs::ScratchVector<Item> fields(positions.size());
    for (size_t field = 0; field < size; ++field) {
      for (size_t row = 0; row < positions.size(); ++row) {
        fields[row] = {values[row * size + field], positions[row]};
      }
      Convert(children[field], count, fields, converted);
    }
    ConvertOthers(result, others, converted);
    FailWithFields(result, items, converted);
  }

  void ConvertToList(Vector& result, idx_t count, Items items,
                     ValidityMask& converted) {
    const auto& type = result.GetType();
    const bool is_array = type.id() == LogicalTypeId::ARRAY;
    const bool is_map = type.id() == LogicalTypeId::MAP;
    const auto array_size = is_array ? ArrayType::GetSize(type) : 0;
    OtherValues others;
    irs::ScratchVector<ArrayRow> rows(items.size());
    auto* last_row = rows.data();
    irs::TrackedVector<Item> objects;
    idx_t element_count = 0;
    for (const auto& item : items) {
      const auto type_id = item.node.GetTypeId();
      if (is_map && type_id == VariantLogicalType::OBJECT) {
        objects.push_back(item);
        continue;
      }
      if (type_id != VariantLogicalType::ARRAY) {
        AddOther(result, item, type_id, others, converted);
        continue;
      }
      const typename Node::Array array{item.node};
      if (is_array && array.size() != array_size) {
        Fail(result, item.position, converted, [&] {
          return absl::StrCat("Array size '", array_size,
                              "' was expected, found '", array.size(),
                              "', can't convert VARIANT");
        });
        continue;
      }
      const auto first = is_array ? item.position * array_size : element_count;
      *last_row++ = {array, first, item.position};
      element_count += array.size();
    }
    const std::span<const ArrayRow> arrays{rows.data(), last_row};

    if (is_array) {
      ConvertElements(ArrayVector::GetChildMutable(result), count * array_size,
                      arrays, result, converted);
      ConvertOthers(result, others, converted);
      return;
    }
    auto* const lists = FlatVector::GetDataMutable<list_entry_t>(result);
    std::fill_n(lists, count, list_entry_t{});
    if (objects.empty() || !arrays.empty()) {
      for (const auto& row : arrays) {
        lists[row.position] = {row.first, row.array.size()};
      }
      ListVector::Reserve(result, element_count);
      ConvertElements(ListVector::GetChildMutable(result), element_count,
                      arrays, result, converted);
      ListVector::SetListSize(result, element_count);
      if (is_map) {
        CheckKeys(result, count, arrays, converted);
      }
      if (!objects.empty()) {
        ConvertObjectsApart(result, objects, converted);
      }
    } else {
      ConvertObjects(result, count, objects, converted);
    }
    ConvertOthers(result, others, converted);
  }

  void ConvertElements(Vector& elements, idx_t count,
                       std::span<const ArrayRow> rows, Vector& result,
                       ValidityMask& converted) {
    const auto& type = elements.GetType();
    const auto type_id = VariantTypes::FromSQL(type.id());
    const bool is_single = !type.IsNested() && !type.IsJSONType();
    OtherValues others;
    irs::ScratchVector<Item> items;
    size_t item_count = 0;
    for (const auto& [array, first, _] : rows) {
      const auto size = array.size();
      if (size == 0) {
        continue;
      }
      VariantFixedValues fixed;
      if (is_single && VariantTypes::FixedSize(array[0].GetTypeId()) != 0) {
        fixed = array.GetFixedValues();
      }
      if (!fixed.data) {
        if (items.empty()) {
          items.resize(count);
        }
        auto* const values = items.data() + item_count;
        for (idx_t i = 0; i < size; ++i) {
          values[i] = {array[i], static_cast<uint32_t>(first + i)};
        }
        item_count += size;
      } else if (fixed.type_id == type_id) {
        memcpy(FlatVector::GetDataMutable(elements) + first * fixed.value_size,
               fixed.data, size * fixed.value_size);
      } else {
        others.Add(others.leaves.Add(fixed, size), static_cast<uint32_t>(first),
                   static_cast<uint32_t>(size));
      }
    }
    ValidityMask converted_elements{count};
    Convert(elements, count, {items.data(), item_count}, converted_elements);
    ConvertOthers(elements, others, converted_elements);
    if (converted_elements.CanHaveNull()) {
      for (const auto& [array, first, position] : rows) {
        if (!converted_elements.CheckAllValid(first + array.size(), first)) {
          FailWithPart(result, position, converted);
        }
      }
    }
  }

  void ConvertObjects(Vector& result, idx_t count, Items objects,
                      ValidityMask& converted) {
    auto* const lists = FlatVector::GetDataMutable<list_entry_t>(result);
    irs::TrackedVector<string_t> names;
    irs::TrackedVector<Item> values;
    for (const auto& [node, position] : objects) {
      const typename Node::Object object{node};
      const auto fields = _key_sorter.Sort(object, 0);
      lists[position] = {names.size(), fields.size()};
      for (const auto& field : fields) {
        values.push_back(
          {object.Value(field.position), static_cast<uint32_t>(names.size())});
        names.push_back(field.key);
      }
    }
    const auto size = names.size();
    if (size == 0) {
      return;
    }
    ListVector::Reserve(result, size);
    auto& keys = MapVector::GetKeys(result);
    Vector texts{LogicalType::VARCHAR, data_ptr_cast(names.data()), size};
    ValidityMask converted_elements{size};
    VectorOperations::Copy(
      ConvertColumn(texts, keys.GetType(), size, converted_elements), keys,
      size, 0, 0);
    Convert(MapVector::GetValues(result), size, values, converted_elements);
    ListVector::SetListSize(result, size);
    if (converted_elements.CanHaveNull()) {
      for (const auto& object : objects) {
        const auto [first, length] = lists[object.position];
        if (!converted_elements.CheckAllValid(first + length, first)) {
          FailWithPart(result, object.position, converted);
        }
      }
    }
    if (keys.GetType().id() != LogicalTypeId::VARCHAR) {
      CheckKeys(result, count, objects, converted);
    }
  }

  void ConvertObjectsApart(Vector& result, std::span<Item> objects,
                           ValidityMask& converted) {
    irs::TrackedVector<uint32_t> positions;
    positions.reserve(objects.size());
    for (auto& object : objects) {
      positions.push_back(object.position);
      object.position = static_cast<uint32_t>(positions.size() - 1);
    }
    Vector maps{result.GetType(), objects.size()};
    ValidityMask converted_maps{objects.size()};
    Convert(maps, objects.size(), objects, converted_maps);
    for (size_t i = 0; i < positions.size(); ++i) {
      if (converted_maps.RowIsValid(i)) {
        VectorOperations::Copy(maps, result, i + 1, i, positions[i]);
      } else {
        FailWithPart(result, positions[i], converted);
      }
    }
  }

  template<typename Rows>
  void CheckKeys(Vector& result, idx_t count, const Rows& rows,
                 ValidityMask& converted) {
    FlatVector::SetSize(result, count_t{count});
    const auto& validity = FlatVector::Validity(result);
    MapValidityChecker checker{result, MapVector::GetKeys(result)};
    for (const auto& row : rows) {
      if (!validity.RowIsValid(row.position)) {
        continue;
      }
      const auto reason = checker.CheckRow(row.position);
      if (reason != MapInvalidReason::VALID) {
        Fail(result, row.position, converted, [&] {
          return reason == MapInvalidReason::DUPLICATE_KEY
                   ? "Map keys must be unique, can't convert VARIANT"
                   : "Map keys can not be NULL, can't convert VARIANT";
        });
      }
    }
  }

  void AddOther(Vector& result, const Item& item, VariantLogicalType type_id,
                OtherValues& others, ValidityMask& converted) {
    switch (type_id) {
      case VariantLogicalType::VARIANT_NULL:
        FlatVector::SetNull(result, item.position, true);
        break;
      case VariantLogicalType::OBJECT:
      case VariantLogicalType::ARRAY:
        if (result.GetType().id() == LogicalTypeId::VARCHAR) {
          if (!others.texts) {
            others.texts.emplace(others.leaves);
          }
          others.texts->Add(item.position, VariantNode{item.node});
        } else if (result.GetType().id() != LogicalTypeId::UNION ||
                   !ConvertToUnion(result, item)) {
          FailOther(result, item, type_id, converted);
        }
        break;
      default:
        others.Add(others.leaves.Add(item.node, type_id), item.position);
        break;
    }
  }

  bool ConvertToUnion(Vector& result, const Item& item) {
    Vector variant{LogicalType::VARIANT(), 1};
    const Item root{item.node, 0};
    ConvertToVariant(variant, 1, {&root, 1});
    RecursiveUnifiedVectorFormat format;
    Vector::RecursiveToUnifiedFormat(variant, format);
    const UnifiedVariantVectorData data{format};
    Vector value{VariantUtils::ConvertVariantToValue({data, 0, 0}), count_t{1}};
    const auto [member, is_converted] =
      VariantLeaves::CastTo(value, 1, result.GetType(), _client);
    if (is_converted) {
      VectorOperations::Copy(member, result, 1, 0, item.position);
    }
    return is_converted;
  }

  void ConvertOthers(Vector& result, OtherValues& others,
                     ValidityMask& converted) {
    const auto& leaves = others.leaves;
    std::vector<VariantLeaves::Cast> casts;
    casts.reserve(leaves.size());
    bool has_null = false;
    for (size_t group = 0; group < leaves.size(); ++group) {
      auto values = leaves.Values(group);
      const auto count = values.size();
      const auto& cast = casts.emplace_back(
        VariantLeaves::CastTo(values, count, result.GetType(), _client));
      has_null |= FlatVector::Validity(cast.result).CanHaveNull();
    }
    if (others.texts) {
      std::vector<const string_t*> texts;
      texts.reserve(casts.size());
      for (const auto& cast : casts) {
        texts.push_back(FlatVector::GetData<string_t>(cast.result));
      }
      others.texts->Write(texts, result);
    }
    if (others.runs.empty()) {
      return;
    }
    irs::ResolveOr<PrimitiveTypes>(
      result.GetType().InternalType(),
      [&]<typename T> {
        std::vector<const T*> sources;
        sources.reserve(casts.size());
        for (const auto& cast : casts) {
          sources.push_back(FlatVector::GetData<T>(cast.result));
          if constexpr (std::is_same_v<T, string_t>) {
            StringVector::AddHeapReference(result, cast.result);
          }
        }
        auto* const data = FlatVector::GetDataMutable<T>(result);
        for (const auto& run : others.runs) {
          std::copy_n(sources[run.group] + run.index, run.count,
                      data + run.position);
        }
      },
      [&] {
        for (const auto& run : others.runs) {
          VectorOperations::Copy(casts[run.group].result, result,
                                 run.index + run.count, run.index,
                                 run.position);
        }
      });
    if (!has_null) {
      return;
    }
    for (const auto& run : others.runs) {
      const auto& cast = casts[run.group];
      const auto& validity = FlatVector::Validity(cast.result);
      for (uint32_t i = 0; i < run.count; ++i) {
        if (validity.RowIsValid(run.index + i)) {
          continue;
        }
        if (cast.all_converted) {
          FlatVector::SetNull(result, run.position + i, true);
        } else {
          FailValue(result, run.position + i, converted,
                    leaves.Values(run.group).GetValue(run.index + i));
        }
      }
    }
  }

  static void FailWithPart(Vector& result, idx_t position,
                           ValidityMask& converted) {
    FlatVector::SetNull(result, position, true);
    converted.SetInvalid(position);
  }

  static void FailWithFields(Vector& result, Items items,
                             ValidityMask& converted) {
    if (converted.CannotHaveNull()) {
      return;
    }
    for (const auto& item : items) {
      if (!converted.RowIsValid(item.position)) {
        FlatVector::SetNull(result, item.position, true);
      }
    }
  }

  void FailValue(Vector& result, idx_t position, ValidityMask& converted,
                 const Value& value) {
    Fail(result, position, converted, [&] {
      const auto& type = value.type();
      const auto found =
        type.id() == LogicalTypeId::BOOLEAN && !BooleanValue::Get(value)
          ? VariantLogicalType::BOOL_FALSE
          : VariantTypes::FromSQL(type.id());
      return DescribeValue(result.GetType(), found, value.ToString());
    });
  }

  void FailOther(Vector& result, const Item& item, VariantLogicalType type_id,
                 ValidityMask& converted) {
    Fail(result, item.position, converted, [&] {
      Vector text{LogicalType::VARCHAR, 1};
      const Item root{item.node, 0};
      ValidityMask is_text{1};
      Convert(text, 1, {&root, 1}, is_text);
      return DescribeValue(result.GetType(), type_id,
                           text.GetValue(0).ToString());
    });
  }

  static std::string DescribeMissing(const typename Node::Object& object,
                                     const string_t& name) {
    irs::TrackedVector<irs::TrackedString> keys;
    keys.reserve(object.size());
    for (idx_t position = 0; position < object.size(); ++position) {
      if (!object.IsMissing(position)) {
        keys.emplace_back(object.Key(position).AsView());
      }
    }
    absl::c_sort(keys);
    return absl::StrCat("VARIANT(OBJECT(", absl::StrJoin(keys, ","),
                        ")) is missing key '", name.AsView(), "'");
  }

  const LogicalType& _target;
  const optional_ptr<ClientContext> _client;
  CastParameters& _parameters;
  VariantJSONWriter _json_writer;
  VariantKeySorter _key_sorter;
  std::vector<const Vector*> _texts;
  bool _has_failed = false;
};

template<typename Node, typename Root>
bool CastRows(const Vector& variants, Vector& result, idx_t count,
              optional_ptr<ClientContext> client, CastParameters& parameters,
              Root&& root) {
  using Cast = FromVariantCast<Node>;
  irs::ScratchVector<typename Cast::Item> rows(count);
  auto* last_row = rows.data();
  for (uint32_t row = 0; row < count; ++row) {
    last_row->position = row;
    if (root(row, last_row->node)) [[likely]] {
      ++last_row;
    } else {
      FlatVector::SetNull(result, row, true);
    }
  }
  const typename Cast::Items items{rows.data(), last_row};
  Cast cast{variants, result.GetType(), client, parameters};
  ValidityMask converted{count};
  if (result.GetType().id() == LogicalTypeId::UNION) {
    for (const auto& item : items) {
      cast.Fail(result, item.position, converted,
                [] { return "Can't convert VARIANT"; });
    }
  } else {
    cast.Convert(result, count, items, converted);
  }
  return converted.CannotHaveNull();
}

bool CastRows(const Vector& variants, Vector& result, idx_t count,
              optional_ptr<ClientContext> client, CastParameters& parameters) {
  if (variants.GetVectorType() == VectorType::SHREDDED_VECTOR) {
    const VariantIterator rows{variants};
    return CastRows<VariantNode>(variants, result, count, client, parameters,
                                 [&](idx_t row, VariantNode& node)
                                   IRS_FORCE_INLINE {
                                     node = rows.Root(row);
                                     return !node.IsNull();
                                   });
  }
  RecursiveUnifiedVectorFormat format;
  Vector::RecursiveToUnifiedFormat(variants, format);
  const UnifiedVariantVectorData rows{format};
  return CastRows<PlainVariantNode>(variants, result, count, client, parameters,
                                    [&](idx_t row, PlainVariantNode& node)
                                      IRS_FORCE_INLINE {
                                        node = {rows, row, 0};
                                        return rows.RowIsValid(row);
                                      });
}

optional_ptr<Vector> GetTypedValues(Vector& variants) {
  if (variants.GetVectorType() != VectorType::SHREDDED_VECTOR) {
    return nullptr;
  }
  auto& shredded = ShreddedVector::GetShreddedVector(variants);
  auto& typed =
    shredded.GetType().id() == LogicalTypeId::STRUCT
      ? StructVector::GetEntries(shredded)[VariantStats::TYPED_VALUE_INDEX]
      : shredded;
  return typed.GetType().IsNested() ? nullptr : &typed;
}

bool CastTypedValues(const Vector& variants, Vector& values, Vector& result,
                     idx_t count, optional_ptr<ClientContext> client,
                     CastParameters& parameters) {
  const auto& type = result.GetType();
  const bool has_others = !ShreddedVector::IsFullyShredded(variants);
  if (!has_others && values.GetType() == type) {
    result.Reference(values);
    return true;
  }
  using Cast = FromVariantCast<PlainVariantNode>;
  Cast cast{variants, type, client, parameters};
  ValidityMask converted{count};
  const auto column = cast.ConvertColumn(values, type, count, converted);
  if (!has_others) {
    result.Reference(column);
    return converted.CannotHaveNull();
  }
  VectorOperations::Copy(column, result, count, 0, 0);
  const VariantIterator rows{variants};
  auto& validity = FlatVector::ValidityMutable(result);
  irs::TrackedVector<Cast::Item> others;
  for (uint32_t row = 0; row < count; ++row) {
    const auto root = rows.Root(row);
    if (const auto* other = root.GetUnshredded()) {
      others.push_back({*other, row});
      validity.SetValid(row);
    }
  }
  cast.Convert(result, count, others, converted);
  return converted.CannotHaveNull();
}

bool CastFromVariant(Vector& variants, Vector& result, idx_t count,
                     CastParameters& parameters) {
  SDB_ASSERT(variants.GetType().id() == LogicalTypeId::VARIANT);
  optional_ptr<ClientContext> client;
  if (parameters.cast_data) {
    client = downCast<FromVariantCastData>(*parameters.cast_data).client;
  }
  const auto& type = result.GetType();
  if (auto values = GetTypedValues(variants);
      values && !type.IsNested() && !type.IsJSONType()) {
    return CastTypedValues(variants, *values, result, count, client,
                           parameters);
  }
  if (variants.GetVectorType() != VectorType::CONSTANT_VECTOR) {
    return CastRows(variants, result, count, client, parameters);
  }
  const bool converted = CastRows(variants, result, 1, client, parameters);
  result.FlattenAndSetConstant();
  return converted;
}

}  // namespace

BoundCastInfo DefaultCasts::VariantCastSwitch(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target) {
  D_ASSERT(source.id() == LogicalTypeId::VARIANT);
  switch (target.id()) {
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::MAP:
    case LogicalTypeId::UNION:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::ENUM:
      break;
    default:
      if (!VariantTypes::Has(target.id())) {
        return TryVectorNullCast;
      }
  }
  return BoundCastInfo(CastFromVariant,
                       std::make_unique<FromVariantCastData>(input.context));
}

}  // namespace duckdb
