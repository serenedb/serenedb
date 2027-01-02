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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/oid.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/optionally_owned_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "iresearch/utils/meta/std.hpp"
#include "iresearch/utils/serializer/serialization_traits.hpp"

namespace duckdb {

using RenumberType = absl::FunctionRef<sdb::catalog::Oid(sdb::catalog::Oid)>;
//! The type that was written as its oid only
using FindType = absl::FunctionRef<LogicalType(sdb::catalog::Oid)>;
//! An ENUM that was written with its labels, as it is now
using UpdateEnum = absl::FunctionRef<LogicalType(const LogicalType&)>;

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
    idx_t size;
    TypedList(DESERIALIZER& deserializer, idx_t size)
      : List(deserializer), typed(deserializer), size(size) {}

   public:
    idx_t Size() const { return size; }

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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED), ERR_MSG(error));
  }

  // Read into an existing value
  template<typename T>
  void ReadProperty(this auto& self, const field_id_t field_id, const char* tag,
                    T& ret) {
    self.OnPropertyBegin(field_id, tag);
    ret = self.template Read<T>();
    self.OnPropertyEnd();
  }

  // Read and return a value
  template<typename T>
  T ReadProperty(this auto& self, const field_id_t field_id, const char* tag) {
    self.OnPropertyBegin(field_id, tag);
    auto ret = self.template Read<T>();
    self.OnPropertyEnd();
    return ret;
  }

  // Default Value return
  template<typename T>
  T ReadPropertyWithDefault(this auto& self, const field_id_t field_id,
                            const char* tag) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      self.OnOptionalPropertyEnd(false);
      return SerializationDefaultValue::GetDefault<T>();
    }
    auto ret = self.template Read<T>();
    self.OnOptionalPropertyEnd(true);
    return ret;
  }

  template<typename T>
  T ReadRequiredProperty(this auto& self, const field_id_t field_id,
                         const char* tag) {
    auto ret = self.template ReadPropertyWithDefault<T>(field_id, tag);
    self.RequirePart(tag, IsComplete(ret));
    return ret;
  }

  template<typename T>
  void ReadRequiredProperty(this auto& self, const field_id_t field_id,
                            const char* tag, T& ret) {
    ret = self.template ReadRequiredProperty<T>(field_id, tag);
  }

  void RequirePart(const char* tag, bool present) const {
    if (!present) {
      ThrowInvalid(absl::StrCat("Required part '", tag, "' is missing"));
    }
  }

  void RequireNames(const char* tag, std::span<const Identifier> names) const {
    RequirePart(tag, !IsText() || absl::c_none_of(names, [](const auto& name) {
                  return name.empty();
                }));
  }

  template<typename DERIVED, typename BASE>
  void RequireKind(const char* tag, const BASE& value) const {
    if (!value.template AllowsDownCast<DERIVED>()) {
      ThrowInvalid(absl::StrCat("Property '", tag, "' has an unexpected type"));
    }
  }

  template<typename DERIVED, typename BASE>
  std::unique_ptr<DERIVED> CastProperty(const char* tag,
                                        std::unique_ptr<BASE> value) const {
    if (value) {
      RequireKind<DERIVED>(tag, *value);
    }
    return downCast<DERIVED>(std::move(value));
  }

  template<typename T>
  T ReadPropertyWithExplicitDefault(this auto& self, const field_id_t field_id,
                                    const char* tag, T default_value) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      self.OnOptionalPropertyEnd(false);
      return default_value;
    }
    auto ret = self.template Read<T>();
    self.OnOptionalPropertyEnd(true);
    return ret;
  }

  // Default value in place
  template<typename T>
  void ReadPropertyWithDefault(this auto& self, const field_id_t field_id,
                               const char* tag, T& ret) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      ret = SerializationDefaultValue::GetDefault<T>();
      self.OnOptionalPropertyEnd(false);
      return;
    }
    ret = self.template Read<T>();
    self.OnOptionalPropertyEnd(true);
  }

  template<typename T>
  void ReadPropertyWithExplicitDefault(this auto& self,
                                       const field_id_t field_id,
                                       const char* tag, T& ret,
                                       T default_value) {
    if (!self.OnOptionalPropertyBegin(field_id, tag)) {
      ret = std::move(default_value);
      self.OnOptionalPropertyEnd(false);
      return;
    }
    ret = self.template Read<T>();
    self.OnOptionalPropertyEnd(true);
  }

  // Special case:
  // Read into an existing data_ptr_t
  void ReadProperty(this auto& self, const field_id_t field_id, const char* tag,
                    data_ptr_t ret, idx_t count) {
    self.OnPropertyBegin(field_id, tag);
    self.ReadDataPtr(ret, count);
    self.OnPropertyEnd();
  }

  bool ReadOptionalProperty(this auto& self, const field_id_t field_id,
                            const char* tag, data_ptr_t ret, idx_t count) {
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
    if constexpr (kIsOutside<T>) {
      outside.push_back({&kKind<std::remove_cvref_t<T>>, &entry});
    } else {
      Given<T>().push_back(entry);
    }
  }

  template<typename T>
  bool Has() noexcept {
    return !Given<T>().empty();
  }

  //! Retrieve the last set serialization property of this type
  template<typename T>
  T Get() {
    constexpr std::string_view kMissing =
      "what is read needs a value from outside that isn't there";
    if constexpr (kIsOutside<T>) {
      using Kind = std::remove_cvref_t<T>;
      const auto given =
        std::ranges::find_last(outside, &kKind<Kind>, &Outside::kind);
      SDB_ENSURE(!given.empty(), kMissing);
      return *static_cast<const Kind*>(given.front().value);
    } else {
      const auto& given = Given<T>();
      SDB_ENSURE(!given.empty(), kMissing);
      return given.back();
    }
  }

  //! Unset a serialization property
  template<typename T>
  void Unset() {
    if constexpr (kIsOutside<T>) {
      SDB_ASSERT(outside.back().kind == &kKind<std::remove_cvref_t<T>>);
      outside.pop_back();
    } else {
      Given<T>().pop_back();
    }
  }

  template<typename SELF, typename FUNC>
  void ReadListInternal(this SELF& self, FUNC func) {
    auto size = self.OnListBegin();
    TypedList<SELF> list{self, size};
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

  template<typename T, typename FUNC>
  void ReadOptionalObjects(this auto& self, const field_id_t field_id,
                           const char* tag, std::vector<T>& result, FUNC read) {
    self.ReadOptionalList(field_id, tag, [&](auto& list, idx_t i) {
      if (i == 0) {
        result.reserve(list.Size());
      }
      list.ReadObject([&](auto& object) { result.push_back(read(object)); });
    });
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
    if constexpr (irs::utils::kIsSpecialization<T, std::unique_ptr>) {
      return value != nullptr;
    } else if constexpr (requires { value.begin()->second; }) {
      return absl::c_all_of(
        value, [](const auto& entry) { return IsComplete(entry.second); });
    } else {
      return absl::c_all_of(
        value, [](const auto& element) { return IsComplete(element); });
    }
  }

  template<typename T>
  T Read(this auto& self) {
    if constexpr (std::is_same_v<T, bool>) {
      return self.ReadBool();
    } else if constexpr (std::is_same_v<T, char>) {
      return self.ReadChar();
    } else if constexpr (std::is_same_v<T, int8_t>) {
      return self.ReadSignedInt8();
    } else if constexpr (std::is_same_v<T, uint8_t>) {
      return self.ReadUnsignedInt8();
    } else if constexpr (std::is_same_v<T, int16_t>) {
      return self.ReadSignedInt16();
    } else if constexpr (std::is_same_v<T, uint16_t>) {
      return self.ReadUnsignedInt16();
    } else if constexpr (std::is_same_v<T, int32_t>) {
      return self.ReadSignedInt32();
    } else if constexpr (std::is_same_v<T, uint32_t>) {
      return self.ReadUnsignedInt32();
    } else if constexpr (std::is_same_v<T, int64_t>) {
      return self.ReadSignedInt64();
    } else if constexpr (std::is_same_v<T, uint64_t>) {
      return self.ReadUnsignedInt64();
    } else if constexpr (std::is_same_v<T, hugeint_t>) {
      return self.ReadHugeInt();
    } else if constexpr (std::is_same_v<T, uhugeint_t>) {
      return self.ReadUhugeInt();
    } else if constexpr (std::is_same_v<T, float>) {
      return self.ReadFloat();
    } else if constexpr (std::is_same_v<T, double>) {
      return self.ReadDouble();
    } else if constexpr (std::is_same_v<T, std::string> ||
                         std::is_same_v<T, Identifier>) {
      return T(self.ReadString());
    } else if constexpr (kIsIndex<T>) {
      return T(self.ReadUnsignedInt64());
    } else if constexpr (std::is_same_v<T, optional_idx>) {
      const auto index = self.ReadUnsignedInt64();
      return index == DConstants::INVALID_INDEX ? optional_idx()
                                                : optional_idx(index);
    } else if constexpr (std::is_enum_v<T>) {
      if (self.deserialize_enum_from_string) {
        return EnumFromString<T>(self.ReadString());
      }
      return static_cast<T>(self.template Read<std::underlying_type_t<T>>());
    } else if constexpr (kHasDeserialize<T>) {
      self.OnObjectBegin();
      auto value = T::Deserialize(self);
      self.OnObjectEnd();
      return value;
    } else if constexpr (irs::utils::kIsSpecialization<T,
                                                       optionally_owned_ptr>) {
      return T(self.template Read<std::unique_ptr<typename T::element_type>>());
    } else if constexpr (irs::utils::kIsSpecialization<T, std::unique_ptr> ||
                         irs::utils::kIsSpecialization<T, std::shared_ptr>) {
      using Element = T::element_type;
      T pointer;
      if (self.OnNullableBegin()) {
        self.OnObjectBegin();
        if constexpr (kHasDeserialize<Element>) {
          pointer = Element::Deserialize(self);
        } else {
          pointer = std::make_unique<Element>(self.template Read<Element>());
        }
        self.OnObjectEnd();
      }
      self.OnNullableEnd();
      return pointer;
    } else if constexpr (irs::utils::kIsSpecialization<T, std::optional>) {
      T value;
      if (self.OnNullableBegin()) {
        value = self.template Read<typename T::value_type>();
      }
      self.OnNullableEnd();
      return value;
    } else if constexpr (irs::utils::kIsSpecialization<T, std::pair>) {
      self.OnObjectBegin();
      auto first =
        self.template ReadProperty<typename T::first_type>(0, "first");
      auto second =
        self.template ReadProperty<typename T::second_type>(1, "second");
      self.OnObjectEnd();
      return {std::move(first), std::move(second)};
    } else {
      T values;
      const auto size = self.OnListBegin();
      for (idx_t i = 0; i < size; i++) {
        if constexpr (irs::utils::kIsMap<T>) {
          self.OnObjectBegin();
          auto key = self.template ReadProperty<typename T::key_type>(0, "key");
          auto value =
            self.template ReadProperty<typename T::mapped_type>(1, "value");
          self.OnObjectEnd();
          values[std::move(key)] = std::move(value);
        } else {
          auto value = self.template Read<typename T::value_type>();
          if constexpr (requires { values.push_back(std::move(value)); }) {
            values.push_back(std::move(value));
          } else {
            values.emplace(std::move(value));
          }
        }
      }
      self.OnListEnd();
      return values;
    }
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("ReadChar not implemented"));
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
  struct Outside {
    const void* kind;
    const void* value;
  };

  template<typename Kind>
  static constexpr char kKind = 0;
  template<typename T>
  static constexpr bool kIsOutside =
    std::is_class_v<std::remove_cvref_t<T>> && std::is_reference_v<T> &&
    !std::is_same_v<std::remove_cvref_t<T>, ClientContext> &&
    !std::is_same_v<std::remove_cvref_t<T>, LogicalType>;

  template<typename T>
  auto& Given() noexcept {
    using Kind = std::remove_cvref_t<T>;
    if constexpr (std::is_same_v<Kind, ClientContext>) {
      return contexts;
    } else if constexpr (std::is_same_v<Kind, LogicalType>) {
      return types;
    } else if constexpr (std::is_same_v<Kind, RenumberType>) {
      return renumber_types;
    } else if constexpr (std::is_same_v<Kind, FindType>) {
      return find_types;
    } else if constexpr (std::is_same_v<Kind, UpdateEnum>) {
      return update_enums;
    } else {
      static_assert(std::is_same_v<Kind, ExpressionType>);
      return expression_types;
    }
  }

  std::vector<std::reference_wrapper<ClientContext>> contexts;
  std::vector<std::reference_wrapper<const LogicalType>> types;
  std::vector<RenumberType> renumber_types;
  std::vector<FindType> find_types;
  std::vector<UpdateEnum> update_enums;
  std::vector<ExpressionType> expression_types;
  std::vector<Outside> outside;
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
