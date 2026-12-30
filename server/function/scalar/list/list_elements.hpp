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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_range.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/function/aggregate/sql_value_map.hpp"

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
  irs::TrackedFlatHashSet<T, SQLValueHashFunction<T>, SQLValueEquality<T>>;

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
bool HasElement(std::span<const T> elements, const T& wanted) {
  constexpr size_t kBlock = 64;
  for (; elements.size() >= kBlock; elements = elements.subspan(kBlock)) {
    if (IsAmongFew(elements.first(kBlock), wanted)) {
      return true;
    }
  }
  return IsAmongFew(elements, wanted);
}

template<typename T>
class ListElements {
 public:
  explicit ListElements(const Vector& lists) : _lists{&lists} {
    const auto* elements = &ListVector::GetChild(lists);
    if (elements->GetType().id() == LogicalTypeId::SQLNULL) {
      return;
    }
    if (kIsText &&
        elements->GetType().InternalType() != PhysicalType::VARCHAR) {
      if (KeepUsedElements()) {
        elements = &ListVector::GetChild(*_lists);
      }
      _keys.emplace(LogicalType::BLOB, elements->size());
      CreateSortKeyHelpers::CreateSortKeyWithValidity(
        *elements, *_keys, OrderModifiers(), elements->size());
      elements = &*_keys;
    }
    elements->ToUnifiedFormat(_format);
    _values = UnifiedVectorFormat::GetDataUnsafe<T>(_format);
    _is_flat = !_format.sel->IsSet();
    _is_plain = _is_flat && _format.validity.CannotHaveNull();
  }

  ListElements(const ListElements&) = delete;
  ListElements& operator=(const ListElements&) = delete;

  const Vector& Lists() const { return *_lists; }
  bool ComparesKeys() const { return kIsText && _keys; }

  std::span<const T> Of(const list_entry_t& list) {
    if (_is_plain) {
      return {_values + list.offset, list.length};
    }
    if (_list != list) {
      Load(list);
    }
    return _elements;
  }

  idx_t RowOf(const list_entry_t& list, idx_t position) const {
    return _is_plain || _elements.data() != _gathered.data()
             ? list.offset + position
             : _rows[position];
  }

 private:
  static constexpr bool kIsText = std::is_same_v<T, string_t>;

  bool KeepUsedElements() {
    if (_lists->GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      return false;
    }
    auto lists = _lists->template Values<list_entry_t>();
    idx_t count = 0;
    for (const auto list : lists) {
      count += list.IsValid() ? list.GetValueUnsafe().length : 0;
    }
    if (count > ListVector::GetListSize(*_lists) / 2) {
      return false;
    }
    SelectionVector rows(count);
    _used.emplace(_lists->GetType(), _lists->size());
    auto writer = FlatVector::Writer<list_entry_t>(*_used, _lists->size());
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
    ListVector::GetChildMutable(*_used).Slice(ListVector::GetChild(*_lists),
                                              rows, size);
    _lists = &*_used;
    return true;
  }

  IRS_NO_INLINE void Load(const list_entry_t& list) {
    _list = list;
    const auto begin = list.offset;
    const auto end = begin + list.length;
    if (_is_flat && _format.validity.CountValid(begin, end) == list.length) {
      _elements = {_values + begin, list.length};
      return;
    }
    if (_gathered.size() < list.length || _gathered.empty()) {
      _gathered.resize(std::max<size_t>(list.length, 1));
      if constexpr (kIsText) {
        _rows.resize(_gathered.size());
      }
    }
    T* const gathered = _gathered.data();
    idx_t* const rows = _rows.data();
    const T* const values = _values;
    size_t count = 0;
    for (idx_t row = begin; values && row < end; ++row) {
      const auto at = _format.sel->get_index(row);
      gathered[count] = values[at];
      if constexpr (kIsText) {
        rows[count] = row;
      }
      count += _format.validity.RowIsValid(at);
    }
    _elements = {gathered, count};
  }

  bool _is_flat = false;
  bool _is_plain = false;
  const Vector* _lists;
  const T* _values = nullptr;
  list_entry_t _list{};
  std::span<const T> _elements;
  irs::ScratchVector<T> _gathered;
  irs::ScratchVector<idx_t> _rows;
  std::optional<Vector> _used;
  std::optional<Vector> _keys;
  UnifiedVectorFormat _format;
};

template<typename T>
class ListWriter {
 public:
  ListWriter(const ListElements<T>& elements, Vector& result)
    : _elements{elements},
      _source{ListVector::GetChild(elements.Lists())},
      _result{result},
      _begin{ListVector::GetListSize(result)},
      _size{_begin} {
    if (elements.Lists().GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      Reserve(_source.size());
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
      ListVector::Append(_result, _source,
                         SelectionVector(_rows.data(), _rows.size()),
                         _rows.size());
      return;
    }
    if constexpr (std::is_same_v<T, string_t>) {
      if (_size != _begin) {
        StringVector::AddHeapReference(ListVector::GetChildMutable(_result),
                                       _source);
      }
    }
    ListVector::SetListSize(_result, _size);
  }

 private:
  const ListElements<T>& _elements;
  const Vector& _source;
  Vector& _result;
  const idx_t _begin;
  idx_t _size;
  idx_t _room = 0;
  T* _values = nullptr;
  irs::TrackedVector<sel_t> _rows;
};

inline const LogicalType& CommonElementType(const Vector& lhs,
                                            const Vector& rhs) {
  const auto& type = ListType::GetChildType(lhs.GetType());
  return type.id() == LogicalTypeId::SQLNULL
           ? ListType::GetChildType(rhs.GetType())
           : type;
}

}  // namespace duckdb
