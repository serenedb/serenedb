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
#include <absl/base/dynamic_annotations.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <bit>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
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
  irs::containers::FlatHashSet<T, absl::Hash<T>, SQLValueEquality<T>>;

template<typename T>
using ElementPositions = sql_value_map_t<T, idx_t>;

template<typename T>
inline constexpr size_t kFewElements =
  std::is_integral_v<T> ? 512 / sizeof(T) : 16;

template<typename T>
IRS_FORCE_INLINE auto AreSame(const T& left, const T& right) {
  if constexpr (std::is_same_v<T, string_t> || std::is_same_v<T, interval_t>) {
    return Equals::Operation(left, right);
  } else if constexpr (std::is_integral_v<T> || std::is_same_v<T, uhugeint_t>) {
    return left == right;
  } else {
    return (left == right) | ((left != left) & (right != right));
  }
}

template<typename T>
bool IsAmongFew(std::span<const T> elements, const T& wanted) {
  if constexpr (std::is_arithmetic_v<T>) {
    using Found = std::conditional_t<std::is_integral_v<T>, T, bool>;
    Found found = 0;
    for (const T element : elements) {
      found |= static_cast<Found>(AreSame(element, wanted));
    }
    return found != 0;
  } else {
    return absl::c_any_of(
      elements, [&](const T& element) { return AreSame(element, wanted); });
  }
}

struct EveryElement {
  constexpr bool operator()(size_t) const { return true; }
};

template<typename T>
class ElementLanes {
  using Lanes = irs::simd::Vec<T, 32 / sizeof(T)>;

 public:
  static constexpr size_t kCount = irs::simd::kLanes<Lanes>;

  explicit ElementLanes(const T& wanted) : _wanted{Lanes{} + wanted} {}

  IRS_FORCE_INLINE auto Matches(const T* elements) const {
    return AreSame(irs::simd::Load<Lanes>(elements), _wanted);
  }

 private:
  const Lanes _wanted;
};

template<>
class ElementLanes<string_t> {
  using Lanes = irs::simd::U64x4;
  using Words = irs::simd::U64x2;
  static_assert(sizeof(string_t) == sizeof(Words));

 public:
  static constexpr size_t kCount = irs::simd::kLanes<Lanes>;

  explicit ElementLanes(const string_t& wanted)
    : _wanted{irs::simd::Join(irs::simd::Load<Words>(&wanted),
                              irs::simd::Load<Words>(&wanted))} {
    SDB_ASSERT(wanted.IsInlined());
  }

  IRS_FORCE_INLINE auto Matches(const string_t* elements) const {
    const Lanes low = irs::simd::Load<Lanes>(elements) ^ _wanted;
    const Lanes high = irs::simd::Load<Lanes>(elements + 2) ^ _wanted;
    return (__builtin_shufflevector(low, high, 0, 2, 4, 6) |
            __builtin_shufflevector(low, high, 1, 3, 5, 7)) == uint64_t{0};
  }

 private:
  const Lanes _wanted;
};

template<typename T>
IRS_FORCE_INLINE std::optional<uint32_t> MatchesOfPart(
  const ElementLanes<T>& lanes, const T* elements, size_t size) {
  const auto* readable =
    ReadableWithinPage(reinterpret_cast<const char*>(elements),
                       ElementLanes<T>::kCount * sizeof(T));
  if (!readable) {
    return std::nullopt;
  }
  return irs::simd::MoveMask(
           lanes.Matches(reinterpret_cast<const T*>(readable))) &
         ((uint64_t{1} << size) - 1);
}

inline constexpr size_t kFirstElements = 2;
inline constexpr size_t kManyTexts = 16;

template<typename T, typename IsValid>
IRS_NO_INLINE idx_t FindAfterFirst(const T* values, size_t size, T wanted,
                                   const IsValid& is_valid) {
  const ElementLanes<T> lanes{wanted};
  constexpr size_t kCount = ElementLanes<T>::kCount;
  constexpr size_t kBlock = 4 * kCount;
  const auto matches = [&](const T* from)
                         IRS_FORCE_INLINE { return lanes.Matches(from); };
  const auto first_valid = [&](size_t at, uint32_t found) -> idx_t {
    for (; found != 0; found &= found - 1) {
      const size_t position = at + std::countr_zero(found);
      if (is_valid(position)) {
        return position;
      }
    }
    return DConstants::INVALID_INDEX;
  };
  size_t at = kFirstElements;
  while (at + kCount <= size) {
    if (at + kBlock <= size &&
        !irs::simd::AnyHighBit(matches(values + at) |
                               matches(values + at + kCount) |
                               matches(values + at + 2 * kCount) |
                               matches(values + at + 3 * kCount))) {
      at += kBlock;
      continue;
    }
    const auto found =
      first_valid(at, irs::simd::MoveMask(matches(values + at)));
    if (found != DConstants::INVALID_INDEX) {
      return found;
    }
    at += kCount;
  }
  if (at == size) {
    return DConstants::INVALID_INDEX;
  }
  if (const auto found = MatchesOfPart(lanes, values + at, size - at)) {
    return first_valid(at, *found);
  }
  for (; at < size; ++at) {
    if (is_valid(at) && AreSame(values[at], wanted)) {
      return at;
    }
  }
  return DConstants::INVALID_INDEX;
}

template<typename T, typename IsValid = EveryElement>
IRS_FORCE_INLINE idx_t FindElement(std::span<const T> elements, const T& wanted,
                                   const IsValid& is_valid = {}) {
  const T* const begin = elements.data();
  const T* const end = begin + elements.size();
  const auto is_wanted = [&](const T* element) IRS_FORCE_INLINE {
    const auto position = static_cast<size_t>(element - begin);
    if constexpr (std::is_arithmetic_v<T>) {
      return AreSame(*element, wanted) && is_valid(position);
    } else {
      return is_valid(position) && AreSame(*element, wanted);
    }
  };
  for (size_t position = 0; position < kFirstElements; ++position) {
    if (position == elements.size()) {
      return DConstants::INVALID_INDEX;
    }
    if (is_wanted(begin + position)) {
      return position;
    }
  }
  if (elements.size() == kFirstElements) {
    return DConstants::INVALID_INDEX;
  }
  if constexpr (std::is_arithmetic_v<T>) {
    return FindAfterFirst(begin, elements.size(), wanted, is_valid);
  }
  if constexpr (std::is_same_v<T, string_t>) {
    if (elements.size() >= kManyTexts && wanted.IsInlined()) {
      return FindAfterFirst(begin, elements.size(), wanted, is_valid);
    }
  }
  for (const T* element = begin + kFirstElements; element != end; ++element) {
    if (is_wanted(element)) {
      return static_cast<idx_t>(element - begin);
    }
  }
  return DConstants::INVALID_INDEX;
}

template<typename T>
bool HasElement(std::span<const T> elements, const T& wanted) {
  if constexpr (!std::is_arithmetic_v<T>) {
    return FindElement(elements, wanted) != DConstants::INVALID_INDEX;
  } else {
    constexpr size_t kCount = ElementLanes<T>::kCount;
    constexpr size_t kBlock = 8 * kCount;
    const ElementLanes<T> lanes{wanted};
    const T* values = elements.data();
    if (elements.size() < kCount) {
      const auto found = MatchesOfPart(lanes, values, elements.size());
      return found ? *found != 0 : IsAmongFew(elements, wanted);
    }
    const T* const last = values + elements.size() - kCount;
    for (; values + kBlock <= last + kCount; values += kBlock) {
      auto found = lanes.Matches(values);
      for (size_t at = kCount; at < kBlock; at += kCount) {
        found |= lanes.Matches(values + at);
      }
      if (irs::simd::AnyHighBit(found)) {
        return true;
      }
    }
    auto found = lanes.Matches(last);
    for (; values < last; values += kCount) {
      found |= lanes.Matches(values);
    }
    return irs::simd::AnyHighBit(found);
  }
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
    _is_flat = _values->AreFlat();
    _is_plain = _is_flat && _values->AreValid();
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

  template<typename Visit>
  void VisitSearch(Visit&& visit) {
    const T* const values = _values->Data();
    const auto& validity = _values->Validity();
    if (_is_plain) {
      visit([&](const list_entry_t& list, const T& wanted) IRS_FORCE_INLINE {
        return FindElement(std::span{values + list.offset, list.length},
                           wanted);
      });
    } else if (_is_flat) {
      ABSL_ANNOTATE_MEMORY_IS_INITIALIZED(values,
                                          _elements->size() * sizeof(T));
      visit([&](const list_entry_t& list, const T& wanted) IRS_FORCE_INLINE {
        return FindElement(
          std::span{values + list.offset, list.length}, wanted,
          [&](size_t position) IRS_FORCE_INLINE {
            return validity.RowIsValidUnsafe(list.offset + position);
          });
      });
    } else {
      visit([&](const list_entry_t& list, const T& wanted) {
        const auto position = FindElement(Of(list), wanted);
        return position == DConstants::INVALID_INDEX
                 ? position
                 : RowOf(list, position) - list.offset;
      });
    }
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
    if (_lists->GetVectorType() != VectorType::DICTIONARY_VECTOR ||
        _elements->size() <= 2 * _lists->size()) {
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
    if (_is_flat && _values->Validity().CountValid(begin, end) == list.length) {
      _current = {_values->Data() + begin, list.length};
      return;
    }
    if (_gathered.size() < list.length || _gathered.empty()) {
      _gathered.resize(std::max<size_t>(list.length, 1));
      if constexpr (KEEPS_ROWS) {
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
      if constexpr (KEEPS_ROWS) {
        rows[count] = row;
      }
      count += _values->IsValid(index);
    }
    _current = {gathered, count};
  }

  bool _is_flat = false;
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
