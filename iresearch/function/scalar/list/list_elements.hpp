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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/common/types/sql_value_map.hpp"
#include "iresearch/common/types/validity_range.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/default_init_allocator.hpp"

namespace duckdb {

template<typename Visit>
decltype(auto) VisitElementType(const LogicalType& type, Visit&& visit) {
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
    case PhysicalType::UINT8:
      return visit.template operator()<uint8_t>();
    case PhysicalType::INT16:
    case PhysicalType::UINT16:
      return visit.template operator()<uint16_t>();
    case PhysicalType::INT32:
    case PhysicalType::UINT32:
      return visit.template operator()<uint32_t>();
    case PhysicalType::INT64:
    case PhysicalType::UINT64:
      return visit.template operator()<uint64_t>();
    case PhysicalType::INT128:
    case PhysicalType::UINT128:
      return visit.template operator()<uhugeint_t>();
    case PhysicalType::FLOAT:
      return visit.template operator()<float>();
    case PhysicalType::DOUBLE:
      return visit.template operator()<double>();
    case PhysicalType::INTERVAL:
      return visit.template operator()<interval_t>();
    default:
      return visit.template operator()<string_t>();
  }
}

template<typename T>
using ElementSet =
  irs::containers::FlatHashSet<T, SQLValueHashFunction<T>, SQLValueEquality<T>>;

template<typename T>
using ElementPositions =
  irs::containers::FlatHashMap<T, idx_t, SQLValueHashFunction<T>,
                               SQLValueEquality<T>>;

template<typename Table>
void EmptyFor(Table& table, size_t elements) {
  if (table.capacity() / 16 > elements) {
    table.clear();
  } else {
    table.erase(table.begin(), table.end());
  }
  table.reserve(elements);
}

template<typename T>
inline constexpr size_t kFewElements =
  std::is_integral_v<T> ? 512 / sizeof(T) : 16;

template<typename T>
bool IsAmongFew(std::span<const T> elements, const T& wanted) {
  if constexpr (std::is_arithmetic_v<T>) {
    using Found = std::conditional_t<std::is_integral_v<T>, T, bool>;
    Found found = 0;
    for (const T element : elements) {
      found |= static_cast<Found>(Equals::Operation(element, wanted));
    }
    return found != 0;
  } else {
    return absl::c_any_of(elements, [&](const T& element) {
      return Equals::Operation(element, wanted);
    });
  }
}

template<typename T>
std::span<const T> FromBlockWith(std::span<const T> elements, const T& wanted) {
  constexpr size_t kBlock = 64;
  for (; elements.size() >= kBlock; elements = elements.subspan(kBlock)) {
    if (IsAmongFew(elements.first(kBlock), wanted)) {
      return elements;
    }
  }
  return IsAmongFew(elements, wanted) ? elements : std::span<const T>{};
}

template<typename T>
bool HasElement(std::span<const T> elements, const T& wanted) {
  return !FromBlockWith(elements, wanted).empty();
}

template<typename T>
idx_t FindElement(std::span<const T> elements, const T& wanted) {
  auto rest = elements;
  if constexpr (std::is_arithmetic_v<T>) {
    rest = FromBlockWith(elements, wanted);
  }
  for (const T& element : rest) {
    if (Equals::Operation(element, wanted)) {
      return UnsafeNumericCast<idx_t>(&element - elements.data());
    }
  }
  return DConstants::INVALID_INDEX;
}

template<typename T>
class ComparedValues {
 public:
  ComparedValues(const Vector& values, idx_t count) {
    if (NeedsKeys(values)) {
      _keys.emplace(LogicalType::BLOB, count);
      CreateSortKeyHelpers::CreateSortKeyWithValidity(values, *_keys,
                                                      OrderModifiers(), count);
    }
    (_keys ? *_keys : values).ToUnifiedFormat(_format);
    if (values.GetType().id() != LogicalTypeId::SQLNULL) {
      _data = UnifiedVectorFormat::GetDataUnsafe<T>(_format);
    }
  }

  static bool NeedsKeys(const Vector& values) {
    return std::is_same_v<T, string_t> &&
           values.GetType().InternalType() != PhysicalType::VARCHAR &&
           values.GetType().id() != LogicalTypeId::SQLNULL;
  }

  bool AreKeys() const {
    return std::is_same_v<T, string_t> && _keys.has_value();
  }
  bool AreFlat() const { return _data && !_format.sel->IsSet(); }
  bool AreValid() const { return _data && _format.validity.CannotHaveNull(); }
  const ValidityMask& Validity() const { return _format.validity; }
  const T* Data() const { return _data; }

  idx_t IndexOf(idx_t row) const { return _format.sel->get_index(row); }
  bool IsValid(idx_t index) const {
    return _data && _format.validity.RowIsValid(index);
  }

 private:
  const T* _data = nullptr;
  std::optional<Vector> _keys;
  UnifiedVectorFormat _format;
};

template<typename T, bool KEEPS_ROWS = std::is_same_v<T, string_t>>
class ListElements {
 public:
  explicit ListElements(const Vector& lists)
    : ListElements{lists, ListVector::GetChild(lists)} {}

  ListElements(const Vector& lists, const Vector& elements)
    : _lists{&lists}, _elements{&elements} {
    if (ComparedValues<T>::NeedsKeys(elements)) {
      KeepUsedElements();
    }
    _values.emplace(*_elements, _elements->size());
    _is_plain = _values->AreFlat() && _values->AreValid();
  }

  ListElements(const ListElements&) = delete;
  ListElements& operator=(const ListElements&) = delete;

  const Vector& Lists() const { return *_lists; }
  const Vector& Elements() const { return *_elements; }
  bool ComparesKeys() const { return _values->AreKeys(); }

  std::span<const T> Of(const list_entry_t& list) {
    if (_is_plain) {
      return {_values->Data() + list.offset, list.length};
    }
    if (_list != list) {
      Load(list);
    }
    return _current;
  }

  idx_t RowOf(const list_entry_t& list, idx_t position) const {
    return _is_plain || _current.data() != _gathered.data()
             ? list.offset + position
             : _rows[position];
  }

  idx_t FirstNull(const list_entry_t& list) const {
    for (idx_t position = 0; !_is_plain && position < list.length; ++position) {
      if (!_values->IsValid(_values->IndexOf(list.offset + position))) {
        return position;
      }
    }
    return DConstants::INVALID_INDEX;
  }

 private:
  void KeepUsedElements() {
    if (_lists->GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      return;
    }
    auto lists = _lists->template Values<list_entry_t>();
    const auto count = ListVector::GetTotalEntryCount(*_lists);
    if (count > _elements->size() / 2) {
      return;
    }
    SelectionVector rows(count);
    _used_lists.emplace(_lists->GetType(), _lists->size());
    auto writer =
      FlatVector::Writer<list_entry_t>(*_used_lists, _lists->size());
    idx_t size = 0;
    for (const auto list : lists) {
      if (!list.IsValid()) {
        writer.WriteNull();
        continue;
      }
      const auto [offset, length] = list.GetValueUnsafe();
      writer.WriteValue(list_entry_t{size, length});
      for (idx_t i = 0; i < length; ++i) {
        rows.set_index(size++, offset + i);
      }
    }
    _used_elements.emplace(*_elements, rows, size);
    _lists = &*_used_lists;
    _elements = &*_used_elements;
  }

  IRS_NO_INLINE void Load(const list_entry_t& list) {
    _list = list;
    const auto begin = list.offset;
    const auto end = begin + list.length;
    if (_values->AreFlat() &&
        CountValid(_values->Validity(), begin, end) == list.length) {
      _current = {_values->Data() + begin, list.length};
      return;
    }
    if (_gathered.size() < list.length || _gathered.empty()) {
      _gathered.resize(std::max<size_t>(list.length, 1));
      if (KEEPS_ROWS) {
        _rows.resize(_gathered.size());
      }
    }
    T* const gathered = _gathered.data();
    idx_t* const rows = _rows.data();
    const T* const values = _values->Data();
    size_t count = 0;
    for (idx_t row = begin; values && row < end; ++row) {
      const auto index = _values->IndexOf(row);
      gathered[count] = values[index];
      if (KEEPS_ROWS) {
        rows[count] = row;
      }
      count += _values->IsValid(index);
    }
    _current = {gathered, count};
  }

  bool _is_plain = false;
  const Vector* _lists;
  const Vector* _elements;
  std::optional<Vector> _used_lists;
  std::optional<Vector> _used_elements;
  std::optional<ComparedValues<T>> _values;
  list_entry_t _list{};
  std::span<const T> _current;
  irs::ScratchVector<T> _gathered;
  irs::ScratchVector<idx_t> _rows;
};

template<typename T>
class ListWriter {
 public:
  ListWriter(const ListElements<T>& elements, Vector& result)
    : _elements{elements},
      _result{result},
      _begin{ListVector::GetListSize(result)},
      _size{_begin} {
    if (elements.Lists().GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      Reserve(elements.Elements().size());
    }
  }

  void Reserve(idx_t count) {
    if (_size + count > _room && !_elements.ComparesKeys()) {
      ListVector::Reserve(_result, _size + count);
      auto& target = ListVector::GetChildMutable(_result);
      _room = FlatVector::GetCapacity(target);
      _values = reinterpret_cast<T*>(FlatVector::GetDataMutable(target));
    }
  }

  idx_t Size() const { return _size; }

  void Write(const list_entry_t& list, idx_t position, const T& value,
             bool keep) {
    if (!_elements.ComparesKeys()) {
      _values[_size] = value;
    } else if (keep) {
      _rows.push_back(
        UnsafeNumericCast<sel_t>(_elements.RowOf(list, position)));
    }
    _size += keep;
  }

  void Finish() {
    if (_elements.ComparesKeys()) {
      ListVector::Append(_result, _elements.Elements(),
                         SelectionVector(_rows.data(), _rows.size()),
                         _rows.size());
      return;
    }
    if constexpr (std::is_same_v<T, string_t>) {
      if (_size != _begin) {
        StringVector::AddHeapReference(ListVector::GetChildMutable(_result),
                                       _elements.Elements());
      }
    }
    ListVector::SetListSize(_result, _size);
  }

 private:
  const ListElements<T>& _elements;
  Vector& _result;
  const idx_t _begin;
  idx_t _size;
  idx_t _room = 0;
  T* _values = nullptr;
  std::vector<sel_t> _rows;
};

inline const LogicalType& CommonElementType(const Vector& lhs,
                                            const Vector& rhs) {
  const auto& type = ListType::GetChildType(lhs.GetType());
  return type.id() == LogicalTypeId::SQLNULL
           ? ListType::GetChildType(rhs.GetType())
           : type;
}

}  // namespace duckdb
