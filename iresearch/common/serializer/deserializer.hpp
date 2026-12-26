////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <memory>
#include <type_traits>
#include <vector>

#include "catalog/oid.hpp"
#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/serializer/serialization_traits.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/uhugeint.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

using RenumberType = absl::FunctionRef<sdb::catalog::Oid(sdb::catalog::Oid)>;

class Deserializer {
 protected:
  bool deserialize_enum_from_string = false;

 public:
  virtual ~Deserializer() = default;

  bool IsText() const noexcept { return deserialize_enum_from_string; }

  class List {
    friend Deserializer;

   protected:
    Deserializer& deserializer;
    explicit List(Deserializer& deserializer) : deserializer(deserializer) {}

   public:
    // Deserialize an element
    template<typename T>
    T ReadElement();

    //! Deserialize bytes
    template<typename T>
    void ReadElement(data_ptr_t& ptr, idx_t size);

    // Deserialize an object
    template<typename FUNC>
    void ReadObject(FUNC f);
  };

  template<typename DESERIALIZER>
  class TypedList : public List {
    friend Deserializer;

    DESERIALIZER& typed;
    explicit TypedList(DESERIALIZER& deserializer)
      : List(deserializer), typed(deserializer) {}

   public:
    template<typename T>
    T ReadElement() {
      return typed.template Read<T>();
    }

    template<typename T>
    void ReadElement(data_ptr_t& ptr, idx_t size) {
      typed.ReadDataPtr(ptr, size);
    }

    template<typename FUNC>
    void ReadObject(FUNC f) {
      typed.OnObjectBegin();
      f(typed);
      typed.OnObjectEnd();
    }
  };

 public:
  [[noreturn]] virtual void ThrowInvalid(const std::string& error) const {
    throw SerializationException(error);
  }

  virtual bool CanDeserializeProperty(const field_id_t field_id,
                                      const char* tag) = 0;

  // Read into an existing value
  template<typename T>
  inline void ReadProperty(this auto& self, const field_id_t field_id,
                           const char* tag, T& ret) {
    self.OnPropertyBegin(field_id, tag);
    ret = self.template Read<T>();
    self.OnPropertyEnd();
  }

  // Read and return a value
  template<typename T>
  inline T ReadProperty(this auto& self, const field_id_t field_id,
                        const char* tag) {
    self.OnPropertyBegin(field_id, tag);
    auto ret = self.template Read<T>();
    self.OnPropertyEnd();
    return ret;
  }

  // Default Value return
  template<typename T>
  inline T ReadPropertyWithDefault(this auto& self, const field_id_t field_id,
                                   const char* tag) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      self.OnOptionalPropertyEnd(false);
      return std::forward<T>(SerializationDefaultValue::GetDefault<T>());
    }
    auto ret = self.template Read<T>();
    self.OnOptionalPropertyEnd(true);
    return ret;
  }

  template<typename T>
  inline T ReadRequiredProperty(this auto& self, const field_id_t field_id,
                                const char* tag) {
    auto ret = self.template ReadPropertyWithDefault<T>(field_id, tag);
    self.RequirePart(tag, IsComplete(ret));
    return ret;
  }

  template<typename T>
  inline void ReadRequiredProperty(this auto& self, const field_id_t field_id,
                                   const char* tag, T& ret) {
    ret = self.template ReadRequiredProperty<T>(field_id, tag);
  }

  void RequirePart(const char* tag, bool present) const {
    if (!present) {
      ThrowInvalid(absl::StrCat("Required part '", tag, "' is missing"));
    }
  }

  template<typename DERIVED, typename BASE>
  std::unique_ptr<DERIVED> CastProperty(const char* tag,
                                        std::unique_ptr<BASE> value) const {
    auto* derived = dynamic_cast<DERIVED*>(value.get());
    if (value && !derived) {
      ThrowInvalid(absl::StrCat("Property '", tag, "' has an unexpected type"));
    }
    value.release();
    return std::unique_ptr<DERIVED>(derived);
  }

  template<typename T>
  inline T ReadPropertyWithExplicitDefault(this auto& self,
                                           const field_id_t field_id,
                                           const char* tag, T default_value) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      self.OnOptionalPropertyEnd(false);
      return std::forward<T>(default_value);
    }
    auto ret = self.template Read<T>();
    self.OnOptionalPropertyEnd(true);
    return ret;
  }

  // Default value in place
  template<typename T>
  inline void ReadPropertyWithDefault(this auto& self,
                                      const field_id_t field_id,
                                      const char* tag, T& ret) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      ret = std::forward<T>(SerializationDefaultValue::GetDefault<T>());
      self.OnOptionalPropertyEnd(false);
      return;
    }
    ret = self.template Read<T>();
    self.OnOptionalPropertyEnd(true);
  }

  template<typename T>
  inline void ReadPropertyWithExplicitDefault(this auto& self,
                                              const field_id_t field_id,
                                              const char* tag, T& ret,
                                              T default_value) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      ret = std::forward<T>(default_value);
      self.OnOptionalPropertyEnd(false);
      return;
    }
    ret = self.template Read<T>();
    self.OnOptionalPropertyEnd(true);
  }

  // Special case:
  // Read into an existing data_ptr_t
  inline void ReadProperty(this auto& self, const field_id_t field_id,
                           const char* tag, data_ptr_t ret, idx_t count) {
    self.OnPropertyBegin(field_id, tag);
    self.ReadDataPtr(ret, count);
    self.OnPropertyEnd();
  }

  inline bool ReadOptionalProperty(this auto& self, const field_id_t field_id,
                                   const char* tag, data_ptr_t ret,
                                   idx_t count) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      self.OnOptionalPropertyEnd(false);
      return false;
    }
    self.ReadDataPtr(ret, count);
    self.OnOptionalPropertyEnd(true);
    return true;
  }

  //! Set a serialization property
  template<typename T>
  void Set(T entry) {
    Given<T>().push_back(entry);
  }

  template<typename T>
  bool Has() noexcept {
    return !Given<T>().empty();
  }

  //! Retrieve the last set serialization property of this type
  template<typename T>
  T Get() {
    const auto& given = Given<T>();
    SDB_ENSURE(!given.empty(),
               "what is read needs a value from outside that isn't there");
    return given.back();
  }

  //! Unset a serialization property
  template<typename T>
  void Unset() {
    Given<T>().pop_back();
  }

  template<typename SELF, typename FUNC>
  void ReadListInternal(this SELF& self, FUNC func) {
    auto size = self.OnListBegin();
    TypedList<SELF> list{self};
    for (idx_t i = 0; i < size; i++) {
      func(list, i);
    }
    self.OnListEnd();
  }

  template<typename FUNC>
  void ReadList(this auto& self, const field_id_t field_id, const char* tag,
                FUNC func) {
    self.OnPropertyBegin(field_id, tag);
    self.ReadListInternal(func);
    self.OnPropertyEnd();
  }

  template<typename FUNC>
  bool ReadOptionalList(this auto& self, const field_id_t field_id,
                        const char* tag, FUNC func) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      self.OnOptionalPropertyEnd(false);
      return false;
    }
    self.ReadListInternal(func);
    self.OnOptionalPropertyEnd(true);
    return true;
  }

  template<typename FUNC>
  void ReadObject(this auto& self, const field_id_t field_id, const char* tag,
                  FUNC func) {
    self.OnPropertyBegin(field_id, tag);
    self.OnObjectBegin();
    func(self);
    self.OnObjectEnd();
    self.OnPropertyEnd();
  }

  template<typename FUNC>
  bool ReadOptionalObject(this auto& self, const field_id_t field_id,
                          const char* tag, FUNC func) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      self.OnOptionalPropertyEnd(false);
      return false;
    }
    self.OnObjectBegin();
    func(self);
    self.OnObjectEnd();
    self.OnOptionalPropertyEnd(true);
    return true;
  }

 private:
  template<typename T>
  static bool IsComplete(const T& value) {
    if constexpr (is_unique_ptr<T>::value) {
      return value != nullptr;
    } else if constexpr (requires { value.begin()->second; }) {
      return absl::c_all_of(
        value, [](const auto& entry) { return IsComplete(entry.second); });
    } else {
      return absl::c_all_of(
        value, [](const auto& element) { return IsComplete(element); });
    }
  }

  // Deserialize anything implementing a Deserialize method
  template<typename T = void>
  inline typename std::enable_if<has_deserialize<T>::value, T>::type Read(
    this auto& self) {
    self.OnObjectBegin();
    auto val = T::Deserialize(self);
    self.OnObjectEnd();
    return val;
  }

  // Deserialize a optionally_owned_ptr
  template<typename T, typename ELEMENT_TYPE =
                         typename is_optionally_owned_ptr<T>::ELEMENT_TYPE>
  inline typename std::enable_if<is_optionally_owned_ptr<T>::value, T>::type
  Read(this auto& self) {
    return optionally_owned_ptr<ELEMENT_TYPE>(
      self.template Read<std::unique_ptr<ELEMENT_TYPE>>());
  }

  // Deserialize unique_ptr if the element type has a Deserialize method
  template<typename T,
           typename ELEMENT_TYPE = typename is_unique_ptr<T>::ELEMENT_TYPE>
  inline typename std::enable_if<
    is_unique_ptr<T>::value && has_deserialize<ELEMENT_TYPE>::value, T>::type
  Read(this auto& self) {
    std::unique_ptr<ELEMENT_TYPE> ptr = nullptr;
    auto is_present = self.OnNullableBegin();
    if (is_present) {
      self.OnObjectBegin();
      ptr = ELEMENT_TYPE::Deserialize(self);
      self.OnObjectEnd();
    }
    self.OnNullableEnd();
    return ptr;
  }

  // Deserialize a unique_ptr if the element type does not have a Deserialize
  // method
  template<typename T,
           typename ELEMENT_TYPE = typename is_unique_ptr<T>::ELEMENT_TYPE>
  inline typename std::enable_if<
    is_unique_ptr<T>::value && !has_deserialize<ELEMENT_TYPE>::value, T>::type
  Read(this auto& self) {
    std::unique_ptr<ELEMENT_TYPE> ptr = nullptr;
    auto is_present = self.OnNullableBegin();
    if (is_present) {
      self.OnObjectBegin();
      ptr = std::make_unique<ELEMENT_TYPE>(self.template Read<ELEMENT_TYPE>());
      self.OnObjectEnd();
    }
    self.OnNullableEnd();
    return ptr;
  }

  // Deserialize shared_ptr
  template<typename T = void>
  inline typename std::enable_if<is_shared_ptr<T>::value, T>::type Read(
    this auto& self) {
    using ELEMENT_TYPE = typename is_shared_ptr<T>::ELEMENT_TYPE;
    std::shared_ptr<ELEMENT_TYPE> ptr = nullptr;
    auto is_present = self.OnNullableBegin();
    if (is_present) {
      self.OnObjectBegin();
      ptr = ELEMENT_TYPE::Deserialize(self);
      self.OnObjectEnd();
    }
    self.OnNullableEnd();
    return ptr;
  }

  // Deserialize a duckdb_optional
  template<typename T,
           typename ELEMENT_TYPE = typename is_duckdb_optional<T>::ELEMENT_TYPE>
  inline typename std::enable_if<is_duckdb_optional<T>::value, T>::type Read(
    this auto& self) {
    auto is_present = self.OnNullableBegin();
    T result;
    if (is_present) {
      result = self.template Read<ELEMENT_TYPE>();
    }
    self.OnNullableEnd();
    return result;
  }

  // Deserialize a vector
  template<typename T = void>
  inline typename std::enable_if<is_vector<T>::value, T>::type Read(
    this auto& self) {
    using ELEMENT_TYPE = typename is_vector<T>::ELEMENT_TYPE;
    T vec;
    auto size = self.OnListBegin();
    for (idx_t i = 0; i < size; i++) {
      vec.push_back(self.template Read<ELEMENT_TYPE>());
    }
    self.OnListEnd();
    return vec;
  }

  // Deserialize a map
  template<typename T = void>
  inline typename std::enable_if<is_unordered_map<T>::value, T>::type Read(
    this auto& self) {
    using KEY_TYPE = typename is_unordered_map<T>::KEY_TYPE;
    using VALUE_TYPE = typename is_unordered_map<T>::VALUE_TYPE;

    T map;
    auto size = self.OnListBegin();
    for (idx_t i = 0; i < size; i++) {
      self.OnObjectBegin();
      auto key = self.template ReadProperty<KEY_TYPE>(0, "key");
      auto value = self.template ReadProperty<VALUE_TYPE>(1, "value");
      self.OnObjectEnd();
      map[std::move(key)] = std::move(value);
    }
    self.OnListEnd();
    return map;
  }

  template<typename T = void>
  inline typename std::enable_if<is_map<T>::value, T>::type Read(
    this auto& self) {
    using KEY_TYPE = typename is_map<T>::KEY_TYPE;
    using VALUE_TYPE = typename is_map<T>::VALUE_TYPE;

    T map;
    auto size = self.OnListBegin();
    for (idx_t i = 0; i < size; i++) {
      self.OnObjectBegin();
      auto key = self.template ReadProperty<KEY_TYPE>(0, "key");
      auto value = self.template ReadProperty<VALUE_TYPE>(1, "value");
      self.OnObjectEnd();
      map[std::move(key)] = std::move(value);
    }
    self.OnListEnd();
    return map;
  }

  template<typename T = void>
  inline typename std::enable_if<is_insertion_preserving_map<T>::value, T>::type
  Read(this auto& self) {
    using VALUE_TYPE = typename is_insertion_preserving_map<T>::VALUE_TYPE;
    using KEY_TYPE = typename is_insertion_preserving_map<T>::KEY_TYPE;

    T map;
    auto size = self.OnListBegin();
    for (idx_t i = 0; i < size; i++) {
      self.OnObjectBegin();
      auto key = self.template ReadProperty<KEY_TYPE>(0, "key");
      auto value = self.template ReadProperty<VALUE_TYPE>(1, "value");
      self.OnObjectEnd();
      map[key] = std::move(value);
    }
    self.OnListEnd();
    return map;
  }

  // Deserialize an unordered set
  template<typename T = void>
  inline typename std::enable_if<is_unordered_set<T>::value, T>::type Read(
    this auto& self) {
    using ELEMENT_TYPE = typename is_unordered_set<T>::ELEMENT_TYPE;
    auto size = self.OnListBegin();
    T set;
    for (idx_t i = 0; i < size; i++) {
      set.insert(self.template Read<ELEMENT_TYPE>());
    }
    self.OnListEnd();
    return set;
  }

  // Deserialize a set
  template<typename T = void>
  inline typename std::enable_if<is_set<T>::value, T>::type Read(
    this auto& self) {
    using ELEMENT_TYPE = typename is_set<T>::ELEMENT_TYPE;
    auto size = self.OnListBegin();
    T set;
    for (idx_t i = 0; i < size; i++) {
      set.insert(self.template Read<ELEMENT_TYPE>());
    }
    self.OnListEnd();
    return set;
  }

  // Deserialize a pair
  template<typename T = void>
  inline typename std::enable_if<is_pair<T>::value, T>::type Read(
    this auto& self) {
    using FIRST_TYPE = typename is_pair<T>::FIRST_TYPE;
    using SECOND_TYPE = typename is_pair<T>::SECOND_TYPE;
    self.OnObjectBegin();
    auto first = self.template ReadProperty<FIRST_TYPE>(0, "first");
    auto second = self.template ReadProperty<SECOND_TYPE>(1, "second");
    self.OnObjectEnd();
    return std::make_pair(first, second);
  }

  // Deserialize a priority_queue
  template<typename T = void>
  inline typename std::enable_if<is_queue<T>::value, T>::type Read(
    this auto& self) {
    using ELEMENT_TYPE = typename is_queue<T>::ELEMENT_TYPE;
    T queue;
    auto size = self.OnListBegin();
    for (idx_t i = 0; i < size; i++) {
      queue.emplace(self.template Read<ELEMENT_TYPE>());
    }
    self.OnListEnd();
    return queue;
  }

  // Primitive types
  // Deserialize a bool
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, bool>::value, T>::type Read(
    this auto& self) {
    return self.ReadBool();
  }

  // Deserialize a char
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, char>::value, T>::type Read(
    this auto& self) {
    return self.ReadChar();
  }

  // Deserialize a int8_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, int8_t>::value, T>::type Read(
    this auto& self) {
    return self.ReadSignedInt8();
  }

  // Deserialize a uint8_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, uint8_t>::value, T>::type Read(
    this auto& self) {
    return self.ReadUnsignedInt8();
  }

  // Deserialize a int16_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, int16_t>::value, T>::type Read(
    this auto& self) {
    return self.ReadSignedInt16();
  }

  // Deserialize a uint16_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, uint16_t>::value, T>::type
  Read(this auto& self) {
    return self.ReadUnsignedInt16();
  }

  // Deserialize a int32_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, int32_t>::value, T>::type Read(
    this auto& self) {
    return self.ReadSignedInt32();
  }

  // Deserialize a uint32_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, uint32_t>::value, T>::type
  Read(this auto& self) {
    return self.ReadUnsignedInt32();
  }

  // Deserialize a int64_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, int64_t>::value, T>::type Read(
    this auto& self) {
    return self.ReadSignedInt64();
  }

  // Deserialize a uint64_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, uint64_t>::value, T>::type
  Read(this auto& self) {
    return self.ReadUnsignedInt64();
  }

  // Deserialize a float
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, float>::value, T>::type Read(
    this auto& self) {
    return self.ReadFloat();
  }

  // Deserialize a double
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, double>::value, T>::type Read(
    this auto& self) {
    return self.ReadDouble();
  }

  // Deserialize a string
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, std::string>::value, T>::type
  Read(this auto& self) {
    return self.ReadString();
  }

  // Deserialize an Identifier (stored identically to a plain string)
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, Identifier>::value, T>::type
  Read(this auto& self) {
    return Identifier(self.ReadString());
  }

  // Deserialize a Enum
  template<typename T = void>
  inline typename std::enable_if<std::is_enum<T>::value, T>::type Read(
    this auto& self) {
    if (self.deserialize_enum_from_string) {
      return EnumFromString<T>(self.ReadString());
    } else {
      return (T)self.template Read<typename std::underlying_type<T>::type>();
    }
  }

  // Deserialize a hugeint_t
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, hugeint_t>::value, T>::type
  Read(this auto& self) {
    return self.ReadHugeInt();
  }

  // Deserialize a uhugeint
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, uhugeint_t>::value, T>::type
  Read(this auto& self) {
    return self.ReadUhugeInt();
  }

  // Deserialize a LogicalIndex
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, LogicalIndex>::value, T>::type
  Read(this auto& self) {
    return LogicalIndex(self.ReadUnsignedInt64());
  }

  // Deserialize a PhysicalIndex
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, PhysicalIndex>::value, T>::type
  Read(this auto& self) {
    return PhysicalIndex(self.ReadUnsignedInt64());
  }

  // Deserialize a TableIndex
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, TableIndex>::value, T>::type
  Read(this auto& self) {
    return TableIndex(self.ReadUnsignedInt64());
  }

  // Deserialize a ProjectionIndex
  template<typename T = void>
  inline
    typename std::enable_if<std::is_same<T, ProjectionIndex>::value, T>::type
    Read(this auto& self) {
    return ProjectionIndex(self.ReadUnsignedInt64());
  }

  // Deserialize an optional_idx
  template<typename T = void>
  inline typename std::enable_if<std::is_same<T, optional_idx>::value, T>::type
  Read(this auto& self) {
    auto idx = self.ReadUnsignedInt64();
    return idx == DConstants::INVALID_INDEX ? optional_idx()
                                            : optional_idx(idx);
  }

 public:
  // Hooks for subclasses to override to implement custom behavior
  virtual void OnPropertyBegin(const field_id_t field_id, const char* tag) = 0;
  virtual void OnPropertyEnd() = 0;
  virtual bool OnOptionalPropertyBegin(const field_id_t field_id,
                                       const char* tag) = 0;
  virtual void OnOptionalPropertyEnd(bool present) = 0;

  virtual void OnObjectBegin() = 0;
  virtual void OnObjectEnd() = 0;
  virtual idx_t OnListBegin() = 0;
  virtual void OnListEnd() = 0;
  virtual bool OnNullableBegin() = 0;
  virtual void OnNullableEnd() = 0;

  // Handle primitive types, a serializer needs to implement these.
  virtual bool ReadBool() = 0;
  virtual char ReadChar() {
    throw NotImplementedException("ReadChar not implemented");
  }
  virtual int8_t ReadSignedInt8() = 0;
  virtual uint8_t ReadUnsignedInt8() = 0;
  virtual int16_t ReadSignedInt16() = 0;
  virtual uint16_t ReadUnsignedInt16() = 0;
  virtual int32_t ReadSignedInt32() = 0;
  virtual uint32_t ReadUnsignedInt32() = 0;
  virtual int64_t ReadSignedInt64() = 0;
  virtual uint64_t ReadUnsignedInt64() = 0;
  virtual hugeint_t ReadHugeInt() = 0;
  virtual uhugeint_t ReadUhugeInt() = 0;
  virtual float ReadFloat() = 0;
  virtual double ReadDouble() = 0;
  virtual std::string ReadString() = 0;
  virtual void ReadDataPtr(data_ptr_t& ptr, idx_t count) = 0;

 private:
  using Arguments = std::vector<std::unique_ptr<Expression>>;

  template<typename T>
  auto& Given() noexcept {
    using Kind = std::remove_cvref_t<T>;
    if constexpr (std::is_same_v<Kind, ClientContext>) {
      return contexts;
    } else if constexpr (std::is_same_v<Kind, LogicalType>) {
      return types;
    } else if constexpr (std::is_same_v<Kind, Arguments>) {
      return function_arguments;
    } else if constexpr (std::is_same_v<Kind, RenumberType>) {
      return renumber_types;
    } else {
      static_assert(std::is_same_v<Kind, ExpressionType>);
      return expression_types;
    }
  }

  std::vector<std::reference_wrapper<ClientContext>> contexts;
  std::vector<std::reference_wrapper<const LogicalType>> types;
  std::vector<std::reference_wrapper<const Arguments>> function_arguments;
  std::vector<RenumberType> renumber_types;
  std::vector<ExpressionType> expression_types;
};

template<typename FUNC>
void Deserializer::List::ReadObject(FUNC f) {
  deserializer.OnObjectBegin();
  f(deserializer);
  deserializer.OnObjectEnd();
}

template<typename T>
T Deserializer::List::ReadElement() {
  return deserializer.Read<T>();
}

template<typename T>
void Deserializer::List::ReadElement(data_ptr_t& ptr, idx_t size) {
  deserializer.ReadDataPtr(ptr, size);
}

}  // namespace duckdb
