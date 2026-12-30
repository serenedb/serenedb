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

#include <cstring>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

[[noreturn]] inline void ThrowFlatBufferError(const char* what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                  ERR_MSG("Invalid FlatBuffer: ", what));
}

class FlatBufferVector;

class FlatBufferTable {
 public:
  FlatBufferTable() = default;

  static FlatBufferTable Root(const_data_ptr_t data, idx_t size) {
    if (size < sizeof(uint32_t)) {
      ThrowFlatBufferError("the buffer is too small for its root offset");
    }
    return At(data, size, Load<uint32_t>(data, size, 0));
  }

  bool Exists() const { return data != nullptr; }
  bool Has(idx_t field) const { return FieldOffset(field) != 0; }

  template<typename T>
  T Scalar(idx_t field, T default_value) const {
    const auto offset = FieldOffset(field);
    return offset ? Load<T>(data, size, position + offset) : default_value;
  }

  FlatBufferTable Table(idx_t field) const {
    const auto offset = FieldOffset(field);
    if (!offset) {
      return FlatBufferTable();
    }
    const auto at = position + offset;
    return At(data, size, at + Load<uint32_t>(data, size, at));
  }

  std::string_view String(idx_t field) const;
  FlatBufferVector Vector(idx_t field, idx_t element_size) const;

  //! The table at a position, its vtable checked
  static FlatBufferTable At(const_data_ptr_t data, idx_t size, idx_t position) {
    FlatBufferTable table;
    table.data = data;
    table.size = size;
    table.position = position;
    const auto vtable =
      static_cast<int64_t>(position) - Load<int32_t>(data, size, position);
    if (vtable < 0 || static_cast<idx_t>(vtable) + 4 > size) {
      ThrowFlatBufferError("a vtable is out of bounds");
    }
    table.vtable = static_cast<idx_t>(vtable);
    table.vtable_size = Load<uint16_t>(data, size, table.vtable);
    const auto object_size = Load<uint16_t>(data, size, table.vtable + 2);
    if (table.vtable_size < 4 || table.vtable_size % 2 != 0 ||
        table.vtable + table.vtable_size > size ||
        position + object_size > size) {
      ThrowFlatBufferError("a vtable is malformed");
    }
    table.object_size = object_size;
    return table;
  }

  uint16_t FieldOffset(idx_t field) const {
    if (!data) {
      return 0;
    }
    const idx_t entry = 4 + 2 * field;
    if (entry + 2 > vtable_size) {
      return 0;
    }
    const auto offset = Load<uint16_t>(data, size, vtable + entry);
    if (offset >= object_size && offset != 0) {
      ThrowFlatBufferError("a field is outside its table");
    }
    return offset;
  }

 public:
  template<typename T>
  static T Load(const_data_ptr_t data, idx_t size, idx_t at) {
    if (at > size || sizeof(T) > size - at) {
      ThrowFlatBufferError("a value is out of bounds");
    }
    T value;
    memcpy(&value, data + at, sizeof(T));
    return value;
  }

  const_data_ptr_t data = nullptr;
  idx_t size = 0;
  idx_t position = 0;

 private:
  idx_t vtable = 0;
  uint16_t vtable_size = 0;
  uint16_t object_size = 0;
};

class FlatBufferVector {
 public:
  idx_t Size() const { return count; }
  template<typename T>
  T Scalar(idx_t i) const {
    return FlatBufferTable::Load<T>(data, size, position + i * element_size);
  }
  const_data_ptr_t Element(idx_t i) const {
    return data + position + i * element_size;
  }
  FlatBufferTable Table(idx_t i) const;

  const_data_ptr_t data = nullptr;
  idx_t size = 0;
  idx_t position = 0;
  idx_t count = 0;
  idx_t element_size = 0;
};

inline FlatBufferVector FlatBufferTable::Vector(idx_t field,
                                                idx_t element_size) const {
  FlatBufferVector result;
  const auto offset = FieldOffset(field);
  if (!offset) {
    return result;
  }
  const auto at = position + offset;
  const auto start = at + Load<uint32_t>(data, size, at);
  const auto count = Load<uint32_t>(data, size, start);
  if (count > (size - start - sizeof(uint32_t)) / element_size) {
    ThrowFlatBufferError("a vector is out of bounds");
  }
  result.data = data;
  result.size = size;
  result.position = start + sizeof(uint32_t);
  result.count = count;
  result.element_size = element_size;
  return result;
}

inline std::string_view FlatBufferTable::String(idx_t field) const {
  const auto bytes = Vector(field, 1);
  return std::string_view(const_char_ptr_cast(bytes.data + bytes.position),
                          bytes.count);
}

inline FlatBufferTable FlatBufferVector::Table(idx_t i) const {
  const auto at = position + i * element_size;
  return FlatBufferTable::At(
    data, size, at + FlatBufferTable::Load<uint32_t>(data, size, at));
}

//! Builds a FlatBuffer back to front, as the reference builder does: an object
//! is written before the objects that refer to it, and a reference is the
//! object's distance from the end of the buffer
class FlatBufferBuilder {
 public:
  using Ref = uint32_t;

  Ref CreateString(std::string_view value) {
    PreAlign(value.size() + 1, sizeof(uint32_t));
    Prepend(nullptr, 1);
    Prepend(value.data(), value.size());
    return PrependScalar<uint32_t>(UnsafeNumericCast<uint32_t>(value.size()));
  }

  //! A vector of scalars or structs of element_size bytes each
  Ref CreateVector(const void* elements, idx_t count, idx_t element_size,
                   idx_t alignment) {
    const idx_t bytes = count * element_size;
    PreAlign(bytes, std::max<idx_t>(alignment, sizeof(uint32_t)));
    Prepend(elements, bytes);
    return PrependScalar<uint32_t>(UnsafeNumericCast<uint32_t>(count));
  }

  Ref CreateOffsetVector(std::span<const Ref> refs) {
    PreAlign(refs.size() * sizeof(uint32_t), sizeof(uint32_t));
    for (idx_t i = refs.size(); i-- > 0;) {
      PrependOffset(refs[i]);
    }
    return PrependScalar<uint32_t>(UnsafeNumericCast<uint32_t>(refs.size()));
  }

  void StartTable() {
    fields.clear();
    table_start = Size();
  }

  template<typename T>
  void AddScalar(idx_t field, T value) {
    PreAlign(sizeof(T), sizeof(T));
    Prepend(&value, sizeof(T));
    fields.push_back({field, Size()});
  }

  void AddOffset(idx_t field, Ref ref) {
    PreAlign(sizeof(uint32_t), sizeof(uint32_t));
    PrependOffset(ref);
    fields.push_back({field, Size()});
  }

  void AddStruct(idx_t field, const void* value, idx_t size, idx_t alignment) {
    PreAlign(size, alignment);
    Prepend(value, size);
    fields.push_back({field, Size()});
  }

  Ref EndTable() {
    PreAlign(sizeof(int32_t), sizeof(int32_t));
    Prepend(nullptr, sizeof(int32_t));
    const Ref table = Size();
    idx_t slots = 0;
    for (auto& entry : fields) {
      slots = std::max(slots, entry.field + 1);
    }
    std::vector<uint16_t> vtable(2 + slots, 0);
    vtable[0] = UnsafeNumericCast<uint16_t>(vtable.size() * sizeof(uint16_t));
    vtable[1] = UnsafeNumericCast<uint16_t>(table - table_start);
    for (auto& entry : fields) {
      vtable[2 + entry.field] =
        UnsafeNumericCast<uint16_t>(table - entry.position);
    }
    PreAlign(vtable.size() * sizeof(uint16_t), sizeof(uint16_t));
    Prepend(vtable.data(), vtable.size() * sizeof(uint16_t));
    const Ref vtable_ref = Size();
    const auto soffset = static_cast<int32_t>(vtable_ref - table);
    memcpy(buffer.data() + buffer.size() - table, &soffset, sizeof(soffset));
    return table;
  }

  //! The finished buffer, its root offset first, padded to a multiple of eight
  //! bytes
  std::string_view Finish(Ref root) {
    PreAlign(sizeof(uint32_t), 8);
    PrependOffset(root);
    return std::string_view(
      const_char_ptr_cast(buffer.data() + buffer.size() - Size()), Size());
  }

  std::string_view FinishSizePrefixed(Ref root) {
    PreAlign(2 * sizeof(uint32_t), 8);
    PrependOffset(root);
    const auto size = Size();
    Prepend(&size, sizeof(size));
    return std::string_view(
      const_char_ptr_cast(buffer.data() + buffer.size() - Size()), Size());
  }

 private:
  struct Field {
    idx_t field;
    Ref position;
  };

  Ref Size() const { return UnsafeNumericCast<Ref>(used); }

  void Reserve(idx_t bytes) {
    if (used + bytes <= buffer.size()) {
      return;
    }
    const idx_t capacity =
      std::max<idx_t>(std::max<idx_t>(buffer.size() * 2, 256), used + bytes);
    std::vector<data_t> grown(capacity);
    if (used != 0) {
      memcpy(grown.data() + capacity - used,
             buffer.data() + buffer.size() - used, used);
    }
    buffer = std::move(grown);
  }

  void Prepend(const void* bytes, idx_t size) {
    if (size == 0) {
      return;
    }
    Reserve(size);
    used += size;
    auto target = buffer.data() + buffer.size() - used;
    if (bytes) {
      memcpy(target, bytes, size);
    } else {
      memset(target, 0, size);
    }
  }

  template<typename T>
  Ref PrependScalar(T value) {
    PreAlign(sizeof(T), sizeof(T));
    Prepend(&value, sizeof(T));
    return Size();
  }

  void PrependOffset(Ref ref) {
    const auto value = static_cast<uint32_t>(Size() + sizeof(uint32_t) - ref);
    Prepend(&value, sizeof(value));
  }

  //! Pads so that after prepending size bytes the buffer's distance from its
  //! end is a multiple of alignment
  void PreAlign(idx_t size, idx_t alignment) {
    const idx_t padding = (alignment - ((used + size) % alignment)) % alignment;
    Prepend(nullptr, padding);
  }

  std::vector<data_t> buffer;
  idx_t used = 0;
  std::vector<Field> fields;
  Ref table_start = 0;
};

}  // namespace duckdb
