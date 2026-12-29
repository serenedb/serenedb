////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <charconv>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <iterator>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <ranges>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#define BOOST_PFR_USE_STD_MAKE_INTEGRAL_SEQUENCE 1
#include <boost/pfr.hpp>
#include <boost/pfr/detail/for_each_field.hpp>
#include <boost/pfr/tuple_size.hpp>

static_assert(BOOST_PFR_USE_CPP17);
static_assert(BOOST_PFR_USE_LOOPHOLE == 0);
static_assert(BOOST_PFR_USE_STD_MAKE_INTEGRAL_SEQUENCE);
static_assert(BOOST_PFR_HAS_GUARANTEED_COPY_ELISION);
static_assert(BOOST_PFR_ENABLE_IMPLICIT_REFLECTION);
static_assert(BOOST_PFR_CORE_NAME_ENABLED);
#ifndef BOOST_PFR_FUNCTION_SIGNATURE
static_assert(false);
#endif
#ifndef BOOST_PFR_CORE_NAME_PARSING
static_assert(false);
#endif
static_assert(BOOST_PFR_ENABLED);

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/std.hpp"
#include "iresearch/utils/serializer/serialization_traits.hpp"
#include "iresearch/utils/string/fixed_string.hpp"

namespace irs::utils {
namespace detail {

struct Empty {};

}  // namespace detail

struct ObjectFormat {};
struct TupleFormat {};

template<typename T>
struct Deleted {
  using Type = T;
  bool operator==(const Deleted&) const = default;
};

namespace detail {

template<typename F, typename V, typename A, bool Writing>
class Context {
 public:
  using Format = F;
  using Arg = A;
  using Sink = V;

  explicit Context(V io, const Arg& arg) : _io{io}, _arg{&arg} {}

  decltype(auto) io() const {
    if constexpr (std::is_pointer_v<V>) {
      return *_io;
    } else {
      return _io;
    }
  }

  auto& arg() const noexcept { return *_arg; }

 private:
  static_assert(sizeof(V) == sizeof(void*));
  V _io;
  const Arg* _arg;
};

template<typename T>
concept IsMap =
  std::same_as<std::pair<const typename T::key_type, typename T::mapped_type>,
               typename T::value_type>;

template<typename T>
concept IsSet = std::same_as<typename T::key_type, typename T::value_type>;

template<typename T>
inline constexpr bool kIsStringType =
  kIsSpecialization<T, std::basic_string> ||
  kIsSpecialization<T, std::basic_string_view>;

template<typename T>
struct IsArray : std::false_type {};
template<typename T, size_t N>
struct IsArray<std::array<T, N>> : std::true_type {};

// There is no tests for this and looks like it doesn't work
// So disable for now
// template<typename T>
// struct IsArray<std::span<T>> : std::false_type {};
// template<typename T, size_t N>
// struct IsArray<std::span<T, N>> : std::true_type {};
// template<typename T, size_t N>
// struct IsArray<T[N]> : std::true_type {};

template<typename T>
concept IsRange = requires(std::enable_if_t<!kIsStringType<T>, T> t) {
  t.begin();
  t.end();
};

template<typename T>
concept IsContainer = requires(T t) {
  t.clear();
  t.emplace_back();
};

template<typename T>
concept HasReserve = requires(T t) { t.reserve(1); };

template<typename T>
concept HasResize = requires(T t) { t.resize(1); };

template<typename T>
concept HasAssign = requires(T t) { t.assign(std::string_view{}); };

template<typename Sink, typename F, typename T, typename A>
concept HasWriteOverload = requires(T&& t, Sink& b, const A& arg) {
  SerdeWrite(Context<F, Sink*, A, true>{&b, arg}, t);
};

template<typename Source, typename F, typename T, typename A>
concept HasSourceReadOverload = requires(T& t, Source& src, const A& arg) {
  SerdeRead(Context<F, Source*, A, false>{&src, arg}, t);
};

template<typename Sink, typename T>
concept HasMemberSerialize = requires(const T& t, Sink& b) { t.Serialize(b); };

template<typename T>
concept HasSerdeFields = requires(T& t) { SerdeFields(t); };

template<typename Source, typename T>
concept HasStaticDeserialize = requires(Source& src) {
  { T::Deserialize(src) } -> std::same_as<T>;
};

template<typename Sink>
void WriteString(Sink& sink, std::string_view v) {
  if constexpr (requires { sink.WriteValue(v); }) {
    sink.WriteValue(v);
  } else {
    sink.WriteValue(duckdb::string_t::Unsafe(v));
  }
}

template<typename Source, typename Char, typename Traits, typename Alloc>
void ReadString(Source& src, std::basic_string<Char, Traits, Alloc>& out) {
  if constexpr (std::is_same_v<Char, char>) {
    out = src.ReadString();
  } else {
    const auto s = src.ReadString();
    out.assign(reinterpret_cast<const Char*>(s.data()), s.size());
  }
}

template<typename T>
inline constexpr bool kIsSerializableArithmetic =
  std::is_same_v<T, char> || std::is_same_v<T, int8_t> ||
  std::is_same_v<T, uint8_t> || std::is_same_v<T, int16_t> ||
  std::is_same_v<T, uint16_t> || std::is_same_v<T, int32_t> ||
  std::is_same_v<T, uint32_t> || std::is_same_v<T, int64_t> ||
  std::is_same_v<T, uint64_t> || std::is_same_v<T, size_t> ||
  std::is_same_v<T, float> || std::is_same_v<T, double>;

template<typename T>
[[noreturn]] void ThrowInvalidEnum(int64_t raw) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                  ERR_MSG("Invalid enum value ", raw, " for ",
                          magic_enum::enum_type_name<T>()));
}

template<typename T>
concept IsFlags = magic_enum::customize::enum_range<T>::is_flags;

template<typename T>
constexpr bool IsEnumValue(std::underlying_type_t<T> raw) {
  if constexpr (IsFlags<T>) {
    constexpr auto kUnknown = [] {
      std::underlying_type_t<T> known = 0;
      for (const auto flag : magic_enum::enum_values<T>()) {
        known |= std::to_underlying(flag);
      }
      return ~known;
    }();
    return (raw & kUnknown) == 0;
  } else {
    return magic_enum::enum_contains<T>(raw);
  }
}

}  // namespace detail

template<typename T>
inline constexpr bool kIsString = detail::kIsStringType<std::decay_t<T>>;

template<typename T>
inline constexpr bool kIsArray = detail::IsArray<std::decay_t<T>>::value;

template<typename T>
inline constexpr bool kIsTuple =
  kIsSpecialization<std::decay_t<T>, std::tuple> ||
  kIsSpecialization<std::decay_t<T>, std::pair>;

template<typename T>
inline constexpr bool kIsOptional = kIsSpecialization<T, std::optional>;

template<typename T>
inline constexpr bool kIsUniquePtr = kIsSpecialization<T, std::unique_ptr>;

template<typename T>
inline constexpr bool kIsSharedPtr = kIsSpecialization<T, std::shared_ptr>;

template<typename T>
inline constexpr bool kIsPointer =
  kIsUniquePtr<T> || kIsSharedPtr<T> || std::is_pointer_v<T>;

template<typename T>
inline constexpr bool kIsNullable =
  std::is_empty_v<T> || kIsOptional<T> || kIsPointer<T>;

template<typename T>
inline constexpr bool kIsPrimitive =
  std::is_arithmetic_v<T> || kIsString<T> || std::is_enum_v<T>;

template<typename T>
inline constexpr bool kIsVariant = kIsSpecialization<T, std::variant>;

template<typename T>
inline constexpr bool kIsDeleted = kIsSpecialization<T, Deleted>;

template<typename T>
inline constexpr bool kIsFieldObject =
  detail::HasSerdeFields<T> ||
  (std::is_aggregate_v<T> && !std::is_array_v<T> && !kIsArray<T> &&
   !detail::IsRange<T> && !kIsDeleted<T>);

template<typename T>
auto FieldsOf(T& value) {
  if constexpr (detail::HasSerdeFields<T>) {
    return SerdeFields(value);
  } else {
    auto& [... fields] = value;
    return std::tie(fields...);
  }
}

template<typename T>
inline constexpr bool kIsReference =
  kIsSpecialization<T, std::reference_wrapper>;

template<typename T>
inline constexpr bool kIsSupportedBuiltIn =
  std::is_enum_v<T> || detail::IsContainer<T> || detail::IsRange<T> ||
  detail::IsMap<T> || detail::IsSet<T> || kIsArray<T> || kIsTuple<T> ||
  kIsNullable<T> || kIsPrimitive<T> || std::is_aggregate_v<T> ||
  kIsFieldObject<T> || kIsReference<T>;

template<typename T, typename F, typename A, typename Sink>
inline constexpr bool kIsWritable = kIsSupportedBuiltIn<T> || kIsVariant<T> ||
                                    detail::HasWriteOverload<Sink, F, T, A> ||
                                    detail::HasMemberSerialize<Sink, T>;

template<typename T, typename F, typename A, typename Source>
inline constexpr bool kIsReadable =
  kIsSupportedBuiltIn<T> || kIsVariant<T> ||
  detail::HasSourceReadOverload<Source, F, T, A> ||
  detail::HasStaticDeserialize<Source, T>;

namespace detail {

template<typename Variant, typename ReadInto>
bool ReadVariantIndex(Variant& v, size_t index, ReadInto&& read_into) {
  return [&]<size_t... I>(std::index_sequence<I...>) {
    bool matched = false;
    (
      [&] {
        if (!matched && index == I) {
          read_into(v.template emplace<I>());
          matched = true;
        }
      }(),
      ...);
    return matched;
  }(std::make_index_sequence<std::variant_size_v<Variant>>{});
}

template<typename T>
const T& DefaultValue() {
  static const T kValue{};
  return kValue;
}

template<size_t I>
inline constexpr auto kFieldTag = [] {
  constexpr auto kDigits = [] {
    char digits[std::numeric_limits<size_t>::digits10 + 1];
    return std::to_chars(std::begin(digits), std::end(digits), I).ptr - digits;
  }();
  FixedString<kDigits> tag;
  std::to_chars(tag.value, tag.value + kDigits, I);
  return tag;
}();

template<typename T>
using FieldsOfT = decltype(FieldsOf(std::declval<T&>()));

template<typename T>
bool IsSame(const T& value, const T& base) {
  if constexpr (kIsDeleted<T>) {
    return true;
  } else if constexpr (requires { value.IsSame(base); }) {
    return value.IsSame(base);
  } else if constexpr (kIsPointer<T>) {
    return value == base;
  } else if constexpr (kIsOptional<T>) {
    return value.has_value() == base.has_value() &&
           (!value || IsSame(*value, *base));
  } else if constexpr (kIsVariant<T>) {
    return value.index() == base.index() &&
           [&]<size_t... I>(std::index_sequence<I...>) {
             return ((value.index() != I || IsSame(*std::get_if<I>(&value),
                                                   *std::get_if<I>(&base))) &&
                     ...);
           }(std::make_index_sequence<std::variant_size_v<T>>{});
  } else if constexpr (kIsTuple<T>) {
    return [&]<size_t... I>(std::index_sequence<I...>) {
      return (IsSame(std::get<I>(value), std::get<I>(base)) && ...);
    }(std::make_index_sequence<std::tuple_size_v<T>>{});
  } else if constexpr ((IsMap<T> || IsSet<T>) &&
                       !requires { typename T::key_compare; }) {
    return std::ranges::empty(value) && std::ranges::empty(base);
  } else if constexpr (IsRange<T>) {
    return std::ranges::size(value) == std::ranges::size(base) &&
           absl::c_equal(value, base, [](const auto& lhs, const auto& rhs) {
             return IsSame(lhs, rhs);
           });
  } else if constexpr (kIsFieldObject<T>) {
    const auto fields = FieldsOf(value);
    const auto base_fields = FieldsOf(base);
    return [&]<size_t... I>(std::index_sequence<I...>) {
      return (IsSame(std::get<I>(fields), std::get<I>(base_fields)) && ...);
    }(std::make_index_sequence<std::tuple_size_v<FieldsOfT<const T>>>{});
  } else if constexpr (requires { value == base; }) {
    return value == base;
  } else {
    return false;
  }
}

template<typename Sink, typename T, typename Write>
void WriteProperties(Sink& sink, const T& value, const T& base, Write&& write) {
  sink.OnObjectBegin();
  const auto fields = FieldsOf(value);
  const auto base_fields = FieldsOf(base);
  [&]<size_t... I>(std::index_sequence<I...>) {
    (
      [&] {
        const auto& field = std::get<I>(fields);
        if constexpr (!kIsDeleted<std::remove_cvref_t<decltype(field)>>) {
          const auto& base_field = std::get<I>(base_fields);
          const bool present = !IsSame(field, base_field);
          sink.OnOptionalPropertyBegin(static_cast<duckdb::field_id_t>(I),
                                       kFieldTag<I>.value, present);
          if (present) {
            write(field, base_field);
          }
          sink.OnOptionalPropertyEnd(present);
        }
      }(),
      ...);
  }(std::make_index_sequence<std::tuple_size_v<FieldsOfT<const T>>>{});
  sink.OnObjectEnd();
}

template<typename Source, typename T, typename Read>
void ReadProperties(Source& source, T& value, Read&& read) {
  source.OnObjectBegin();
  auto fields = FieldsOf(value);
  [&]<size_t... I>(std::index_sequence<I...>) {
    (
      [&] {
        auto& field = std::get<I>(fields);
        using F = std::remove_cvref_t<decltype(field)>;
        const bool present = source.OnOptionalPropertyBegin(
          static_cast<duckdb::field_id_t>(I), kFieldTag<I>.value);
        if (present) {
          if constexpr (kIsDeleted<F>) {
            typename F::Type deleted{};
            read(deleted);
          } else {
            read(field);
          }
        }
        source.OnOptionalPropertyEnd(present);
      }(),
      ...);
  }(std::make_index_sequence<std::tuple_size_v<decltype(fields)>>{});
  source.OnObjectEnd();
}

}  // namespace detail

template<typename Source, typename U, typename A = detail::Empty>
void ReadTuple(Source& src, U& out, const A& arg = {}) {
  auto impl = [&arg]<typename T>(this auto& self, T& value,
                                 Source& src) -> void {
    static_assert(kIsReadable<T, TupleFormat, A, Source>,
                  "Type is not readable");

    if constexpr (detail::HasSourceReadOverload<Source, TupleFormat, T, A>) {
      SerdeRead(detail::Context<TupleFormat, Source*, A, false>{&src, arg},
                value);
    } else if constexpr (detail::HasStaticDeserialize<Source, T>) {
      src.OnObjectBegin();
      value = T::Deserialize(src);
      src.OnObjectEnd();
    } else if constexpr (std::is_same_v<T, bool>) {
      value = src.ReadBool();
    } else if constexpr (std::is_enum_v<T>) {
      std::underlying_type_t<T> raw;
      self(raw, src);
      if (!detail::IsEnumValue<T>(raw)) [[unlikely]] {
        detail::ThrowInvalidEnum<T>(static_cast<int64_t>(raw));
      }
      value = static_cast<T>(raw);
    } else if constexpr (std::is_same_v<T, char>) {
      value = static_cast<char>(src.ReadUnsignedInt8());
    } else if constexpr (std::is_same_v<T, int8_t>) {
      value = src.ReadSignedInt8();
    } else if constexpr (std::is_same_v<T, uint8_t>) {
      value = src.ReadUnsignedInt8();
    } else if constexpr (std::is_same_v<T, int16_t>) {
      value = src.ReadSignedInt16();
    } else if constexpr (std::is_same_v<T, uint16_t>) {
      value = src.ReadUnsignedInt16();
    } else if constexpr (std::is_same_v<T, int32_t>) {
      value = src.ReadSignedInt32();
    } else if constexpr (std::is_same_v<T, uint32_t>) {
      value = src.ReadUnsignedInt32();
    } else if constexpr (std::is_same_v<T, int64_t>) {
      value = src.ReadSignedInt64();
    } else if constexpr (std::is_same_v<T, uint64_t>) {
      value = src.ReadUnsignedInt64();
    } else if constexpr (std::is_same_v<T, size_t>) {
      value = static_cast<size_t>(src.ReadUnsignedInt64());
    } else if constexpr (std::is_same_v<T, float>) {
      value = src.ReadFloat();
    } else if constexpr (std::is_same_v<T, double>) {
      value = src.ReadDouble();
    } else if constexpr (kIsString<T>) {
      detail::ReadString(src, value);
    } else if constexpr (kIsOptional<T>) {
      value.reset();
      const bool present = src.OnNullableBegin();
      if (present) {
        auto& v = value.emplace();
        self(v, src);
      }
      src.OnNullableEnd();
    } else if constexpr (kIsUniquePtr<T>) {
      value.reset();
      const bool present = src.OnNullableBegin();
      if (present) {
        value = std::make_unique<typename T::element_type>();
        self(*value, src);
      }
      src.OnNullableEnd();
    } else if constexpr (kIsSharedPtr<T>) {
      value.reset();
      const bool present = src.OnNullableBegin();
      if (present) {
        auto element =
          std::make_shared<std::remove_const_t<typename T::element_type>>();
        self(*element, src);
        value = std::move(element);
      }
      src.OnNullableEnd();
    } else if constexpr (kIsVariant<T>) {
      const size_t index = src.ReadUnsignedInt64();
      const bool matched =
        detail::ReadVariantIndex(value, index, [&](auto& v) { self(v, src); });
      if (!matched) [[unlikely]] {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                        ERR_MSG("Variant index ", index, " out of range"));
      }
    } else if constexpr (kIsFieldObject<T>) {
      value = T{};
      detail::ReadProperties(src, value,
                             [&](auto& field) { self(field, src); });
    } else if constexpr (!std::is_empty_v<T>) {
      const size_t count = src.OnListBegin();
      absl::Cleanup end_list = [&] { src.OnListEnd(); };
      auto check_size = [&](size_t expected) {
        if (count != expected) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                          ERR_MSG("Failed to read: serialized data has ", count,
                                  " element(s), expected ", expected));
        }
      };
      if constexpr (std::is_aggregate_v<T>) {
        check_size(boost::pfr::tuple_size_v<T>);
      } else if constexpr (kIsTuple<T>) {
        check_size(std::tuple_size_v<T>);
      } else if constexpr (kIsArray<T>) {
        check_size(value.size());
      }

      size_t element_idx = 0;
      try {
        if constexpr (std::is_aggregate_v<T>) {
          boost::pfr::for_each_field(value, [&](auto& v) {
            self(v, src);
            ++element_idx;
          });
        } else if constexpr (kIsTuple<T>) {
          std::apply(
            [&](auto&&... args) { ((self(args, src), ++element_idx), ...); },
            value);
        } else if constexpr (kIsArray<T>) {
          for (auto& v : value) {
            self(v, src);
            ++element_idx;
          }
        } else if constexpr (detail::IsSet<T>) {
          value.clear();
          if constexpr (detail::HasReserve<T>) {
            value.reserve(count);
          }
          typename T::value_type v;
          for (; element_idx < count; ++element_idx) {
            self(v, src);
            [[maybe_unused]] bool emplaced = value.emplace(std::move(v)).second;
            SDB_ASSERT(emplaced);
          }
        } else if constexpr (detail::IsMap<T>) {
          value.clear();
          if constexpr (detail::HasReserve<T>) {
            value.reserve(count);
          }
          std::pair<typename T::key_type, typename T::mapped_type> v;
          for (; element_idx < count; ++element_idx) {
            self(v, src);
            [[maybe_unused]] bool emplaced = value.emplace(std::move(v)).second;
            SDB_ASSERT(emplaced);
          }
        } else if constexpr (detail::IsContainer<T> && detail::HasResize<T>) {
          value.resize(count);
          for (auto& v : value) {
            self(v, src);
            ++element_idx;
          }
        } else if constexpr (detail::IsContainer<T>) {
          value.clear();
          if constexpr (detail::HasReserve<T>) {
            value.reserve(count);
          }
          for (; element_idx < count; ++element_idx) {
            self(value.emplace_back(), src);
          }
        }
      } catch (const std::exception& e) {
        irs::pg::ThrowWithContext(
          absl::StrCat("Failed to read element ", element_idx), e);
      }
    } else {
      static_assert(std::is_empty_v<T>, "Other types are not supported");
      [[maybe_unused]] const bool present = src.OnNullableBegin();
      src.OnNullableEnd();
    }
  };

  impl(out, src);
}

template<typename Sink, typename U, typename A = detail::Empty>
void WriteTuple(Sink& b, const U& in, const A& arg = {}) {
  // TODO(gnusi): reserve some space based on layout?
  auto impl = [&]<typename T>(this auto& self, const T& value) -> void {
    static_assert(kIsWritable<T, TupleFormat, A, Sink>, "Type is not writable");

    if constexpr (detail::HasWriteOverload<Sink, TupleFormat, T, A>) {
      SerdeWrite(detail::Context<TupleFormat, Sink*, A, true>{&b, arg}, value);
    } else if constexpr (detail::HasMemberSerialize<Sink, T>) {
      b.OnObjectBegin();
      value.Serialize(b);
      b.OnObjectEnd();
    } else if constexpr (kIsReference<T>) {
      self(value.get());
    } else if constexpr (kIsFieldObject<T>) {
      detail::WriteProperties(
        b, value, detail::DefaultValue<T>(),
        [&](const auto& field, const auto&) { self(field); });
    } else if constexpr (kIsNullable<T>) {
      bool present = false;
      if constexpr (!std::is_empty_v<T>) {
        present = static_cast<bool>(value);
      }
      b.OnNullableBegin(present);
      if (present) {
        if constexpr (!std::is_empty_v<T>) {
          self(*value);
        }
      }
      b.OnNullableEnd();
    } else if constexpr (kIsVariant<T>) {
      self(value.index());
      std::visit([&](const auto& v) { self(v); }, value);
    } else if constexpr (detail::IsRange<T>) {
      const size_t count = std::ranges::size(value);
      b.OnListBegin(count);
      for (const auto& v : value) {
        self(v);
      }
      b.OnListEnd();
    } else if constexpr (kIsTuple<T>) {
      b.OnListBegin(std::tuple_size_v<T>);
      std::apply([&](const auto&... args) { (self(args), ...); }, value);
      b.OnListEnd();
    } else if constexpr (std::is_enum_v<T>) {
      const auto raw = std::to_underlying(value);
      if (!detail::IsEnumValue<T>(raw)) [[unlikely]] {
        detail::ThrowInvalidEnum<T>(static_cast<int64_t>(raw));
      }
      self(raw);
    } else if constexpr (std::is_same_v<T, bool>) {
      b.WriteValue(value);
    } else if constexpr (std::is_same_v<T, char>) {
      b.WriteValue(static_cast<uint8_t>(value));
    } else if constexpr (std::is_same_v<T, size_t>) {
      b.WriteValue(static_cast<uint64_t>(value));
    } else if constexpr (detail::kIsSerializableArithmetic<T>) {
      b.WriteValue(value);
    } else if constexpr (kIsString<T>) {
      detail::WriteString(
        b, std::string_view{reinterpret_cast<const char*>(value.data()),
                            value.size()});
    } else {
      static_assert(false, "Other types are not supported");
    }
  };

  impl(in);
}

namespace detail {

inline constexpr auto kNoOrigin = std::numeric_limits<uint32_t>::max();

template<typename T>
concept IsList = kIsSpecialization<T, std::vector>;

template<typename T>
concept IsOrderedMap = IsMap<T> && requires { typename T::key_compare; };

template<typename T>
struct ListChange {
  std::vector<uint32_t> gone;
  std::vector<uint32_t> places;
  std::vector<T> added;
  std::vector<uint32_t> changed;
};

template<typename Key, typename Entry>
struct MapChange {
  std::vector<Key> gone;
  std::vector<Entry> put;
};

template<typename T>
std::vector<uint32_t> OriginsOf(const std::vector<T>& list,
                                const std::vector<T>& base) {
  std::vector<uint32_t> origins;
  origins.reserve(list.size());
  if constexpr (requires(const T& element) { element.oid; }) {
    containers::FlatHashMap<decltype(T::oid), uint32_t> places;
    uint32_t next = 0;
    for (const auto& element : list) {
      auto origin = next == base.size() ? kNoOrigin : next;
      if (origin != kNoOrigin && base[next].oid != element.oid) {
        if (places.empty()) {
          places.reserve(base.size());
          for (uint32_t place = 0; place != base.size(); ++place) {
            places.emplace(base[place].oid, place);
          }
        }
        const auto it = places.find(element.oid);
        origin =
          it == places.end() || it->second < next ? kNoOrigin : it->second;
      }
      origins.push_back(origin);
      if (origin != kNoOrigin) {
        next = origin + 1;
      }
    }
  } else {
    const auto shorter = std::min(list.size(), base.size());
    size_t front = 0;
    while (front != shorter && IsSame(list[front], base[front])) {
      ++front;
    }
    size_t back = 0;
    while (back != shorter - front &&
           IsSame(list[list.size() - back - 1], base[base.size() - back - 1])) {
      ++back;
    }
    for (size_t i = 0; i != list.size(); ++i) {
      const auto left = list.size() - i;
      origins.push_back(i < front ? static_cast<uint32_t>(i)
                        : left <= back
                          ? static_cast<uint32_t>(base.size() - left)
                          : kNoOrigin);
    }
  }
  return origins;
}

[[noreturn]] inline void ThrowForeignChange() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATA_CORRUPTED),
    ERR_MSG("Failed to read: the change is not one of the value it is for"));
}

template<typename T>
void Apply(ListChange<T>& change, std::vector<T>& list) {
  auto& [gone, places, added, changed] = change;
  std::vector<T> result;
  result.reserve(list.size() + added.size());
  size_t next_gone = 0;
  size_t next_added = 0;
  const auto add = [&] {
    while (next_added != std::min(places.size(), added.size()) &&
           places[next_added] == result.size()) {
      result.push_back(std::move(added[next_added++]));
    }
  };
  for (size_t i = 0; i != list.size(); ++i) {
    if (next_gone != gone.size() && gone[next_gone] == i) {
      ++next_gone;
      continue;
    }
    add();
    result.push_back(std::move(list[i]));
  }
  add();
  if (next_gone != gone.size() || next_added != places.size() ||
      next_added != added.size() ||
      absl::c_any_of(changed,
                     [&](uint32_t place) { return place >= result.size(); })) {
    ThrowForeignChange();
  }
  list = std::move(result);
}

}  // namespace detail

template<typename Sink, typename T>
void WriteTupleChange(Sink& sink, const T& value, const T& base) {
  if constexpr (kIsFieldObject<T> && !detail::HasMemberSerialize<Sink, T> &&
                !detail::HasWriteOverload<Sink, TupleFormat, T,
                                          detail::Empty>) {
    detail::WriteProperties(sink, value, base,
                            [&](const auto& field, const auto& base_field) {
                              WriteTupleChange(sink, field, base_field);
                            });
  } else if constexpr (kIsOptional<T>) {
    const bool both = value && base;
    sink.WriteValue(both);
    if (both) {
      WriteTupleChange(sink, *value, *base);
    } else {
      WriteTuple(sink, value);
    }
  } else if constexpr (detail::IsList<T>) {
    using Element = typename T::value_type;
    const auto origins = detail::OriginsOf(value, base);
    detail::ListChange<std::reference_wrapper<const Element>> change;
    uint32_t next = 0;
    const auto drop_until = [&](size_t end) {
      for (; next != end; ++next) {
        change.gone.push_back(next);
      }
    };
    for (uint32_t i = 0; i != value.size(); ++i) {
      if (origins[i] == detail::kNoOrigin) {
        change.places.push_back(i);
        change.added.emplace_back(value[i]);
        continue;
      }
      drop_until(origins[i]);
      if (!detail::IsSame(value[i], base[next++])) {
        change.changed.push_back(i);
      }
    }
    drop_until(base.size());
    WriteTuple(sink, change);
    for (const auto place : change.changed) {
      WriteTupleChange(sink, value[place], base[origins[place]]);
    }
  } else if constexpr (detail::IsOrderedMap<T>) {
    detail::MapChange<std::reference_wrapper<const typename T::key_type>,
                      std::reference_wrapper<const typename T::value_type>>
      change;
    for (const auto& entry : base) {
      if (!value.contains(entry.first)) {
        change.gone.emplace_back(entry.first);
      }
    }
    for (const auto& entry : value) {
      if (const auto it = base.find(entry.first);
          it == base.end() || !detail::IsSame(entry.second, it->second)) {
        change.put.emplace_back(entry);
      }
    }
    WriteTuple(sink, change);
  } else {
    WriteTuple(sink, value);
  }
}

template<typename Source, typename T>
void ReadTupleChange(Source& source, T& value) {
  if constexpr (kIsFieldObject<T> && !detail::HasStaticDeserialize<Source, T> &&
                !detail::HasSourceReadOverload<Source, TupleFormat, T,
                                               detail::Empty>) {
    detail::ReadProperties(
      source, value, [&](auto& field) { ReadTupleChange(source, field); });
  } else if constexpr (kIsOptional<T>) {
    if (!source.ReadBool()) {
      ReadTuple(source, value);
    } else if (value) {
      ReadTupleChange(source, *value);
    } else {
      detail::ThrowForeignChange();
    }
  } else if constexpr (detail::IsList<T>) {
    detail::ListChange<typename T::value_type> change;
    ReadTuple(source, change);
    detail::Apply(change, value);
    for (const auto place : change.changed) {
      ReadTupleChange(source, value[place]);
    }
  } else if constexpr (detail::IsOrderedMap<T>) {
    using Key = typename T::key_type;
    detail::MapChange<Key, std::pair<Key, typename T::mapped_type>> change;
    ReadTuple(source, change);
    for (const auto& key : change.gone) {
      value.erase(key);
    }
    for (auto& [key, entry] : change.put) {
      value.insert_or_assign(std::move(key), std::move(entry));
    }
  } else {
    ReadTuple(source, value);
  }
}

template<typename Source, typename U, typename A = detail::Empty>
void ReadObject(Source& src, U& out, const A& arg = {}) {
  // Member Serialize/Deserialize is TupleFormat (duckdb)-only, not dispatched
  // here.
  auto impl = [&]<typename T>(this auto& self, T& value) -> void {
    static_assert(!std::is_const_v<T>);

    if constexpr (detail::HasSourceReadOverload<Source, ObjectFormat, T, A>) {
      SerdeRead(detail::Context<ObjectFormat, Source*, A, false>{&src, arg},
                value);
    } else if constexpr (kIsDeleted<T>) {
      typename T::Type deleted{};
      self(deleted);
    } else if constexpr (std::is_same_v<T, bool>) {
      value = src.ReadBool();
    } else if constexpr (std::is_enum_v<T>) {
      const std::string name = src.ReadString();
      auto cast = magic_enum::enum_cast<T>(name, magic_enum::case_insensitive);
      if (!cast) [[unlikely]] {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("Invalid enum value '", name, "' for ",
                                magic_enum::enum_type_name<T>()));
      }
      value = *cast;
    } else if constexpr (detail::kIsSerializableArithmetic<T>) {
      if constexpr (std::is_floating_point_v<T>) {
        value = static_cast<T>(src.ReadDouble());
      } else if constexpr (std::is_signed_v<T>) {
        value = static_cast<T>(src.ReadSignedInt64());
      } else {
        value = static_cast<T>(src.ReadUnsignedInt64());
      }
    } else if constexpr (kIsString<T>) {
      detail::ReadString(src, value);
    } else if constexpr (kIsOptional<T>) {
      value.reset();
      if (src.OnNullableBegin()) {
        self(value.emplace());
      }
    } else if constexpr (kIsUniquePtr<T>) {
      value.reset();
      if (src.OnNullableBegin()) {
        value = std::make_unique<typename T::element_type>();
        self(*value);
      }
    } else if constexpr (kIsSharedPtr<T>) {
      value.reset();
      if (src.OnNullableBegin()) {
        value = std::make_shared<typename T::element_type>();
        self(*value);
      }
    } else if constexpr (kIsVariant<T>) {
      if (!src.OnListBegin()) [[unlikely]] {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("JSON: expected variant [index, value]"));
      }
      const size_t index = src.ReadUnsignedInt64();
      if (!src.NextListElement()) [[unlikely]] {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("JSON: variant missing its value"));
      }
      const bool matched =
        detail::ReadVariantIndex(value, index, [&](auto& v) { self(v); });
      if (!matched) [[unlikely]] {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("Variant index ", index, " out of range"));
      }
      src.OnScopeEnd();
    } else if constexpr (detail::IsMap<T>) {
      using Key = typename T::key_type;
      value.clear();
      src.ForEachObjectField([&](std::string_view name) {
        Key key{};
        if constexpr (kIsString<Key>) {
          if constexpr (detail::HasAssign<Key>) {
            key.assign(name);
          } else {
            key = Key{name};
          }
        } else if constexpr (std::is_enum_v<Key>) {
          auto cast =
            magic_enum::enum_cast<Key>(name, magic_enum::case_insensitive);
          if (!cast) [[unlikely]] {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                            ERR_MSG("Invalid enum map key '", name, "' for ",
                                    magic_enum::enum_type_name<Key>()));
          }
          key = *cast;
        } else {
          static_assert(std::is_integral_v<Key>,
                        "ReadObject: only string/enum/integral map keys are "
                        "supported");
          if (!absl::SimpleAtoi(name, &key)) [[unlikely]] {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
              ERR_MSG("Failed to parse integral map key '", name, "'"));
          }
        }
        typename T::mapped_type val{};
        self(val);
        [[maybe_unused]] const bool emplaced =
          value.emplace(std::move(key), std::move(val)).second;
        SDB_ASSERT(emplaced);
      });
    } else if constexpr (kIsTuple<T>) {
      constexpr size_t kSize = std::tuple_size_v<T>;
      const bool nonempty = src.OnListBegin();
      bool more = nonempty;
      std::apply(
        [&](auto&... elems) {
          (
            [&](auto& elem) {
              if (more) {
                self(elem);
                more = src.NextListElement();
              }
            }(elems),
            ...);
        },
        value);
      if (nonempty) {
        src.OnScopeEnd();
      }
      if (more) [[unlikely]] {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("JSON: tuple has more elements than the fixed size ", kSize));
      }
    } else if constexpr (kIsArray<T>) {
      auto it = value.begin();
      const auto last = value.end();
      src.ForEachListElement([&] {
        if (it == last) [[unlikely]] {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
            ERR_MSG("JSON: array has more elements than the fixed size ",
                    value.size()));
        }
        self(*it++);
      });
    } else if constexpr (std::is_aggregate_v<T>) {
      src.ForEachObjectField([&](std::string_view name) {
        // The arg may remap incoming keys, e.g. lowerCamelCase to the
        // snake_case member names.
        if constexpr (requires { arg.FieldName(name); }) {
          name = arg.FieldName(name);
        }
        bool matched = false;
        boost::pfr::for_each_field_with_name(
          value, [&](std::string_view field_name, auto& fv) {
            if (!matched && field_name == name) {
              self(fv);
              matched = true;
            }
          });
      });
    } else if constexpr (detail::IsSet<T>) {
      value.clear();
      src.ForEachListElement([&] {
        typename T::value_type v;
        self(v);
        [[maybe_unused]] const bool emplaced =
          value.emplace(std::move(v)).second;
        SDB_ASSERT(emplaced);
      });
    } else if constexpr (detail::IsContainer<T>) {
      value.clear();
      src.ForEachListElement([&] { self(value.emplace_back()); });
    } else {
      static_assert(sizeof(T) == 0, "ReadObject: unsupported field type");
    }
  };

  impl(out);
}

template<typename Sink, typename U, typename A = detail::Empty>
void WriteObject(Sink& b, const U& in, const A& arg = {}) {
  auto is_empty = [](this auto&& is_empty, const auto& v) -> bool {
    using V = std::remove_cvref_t<decltype(v)>;
    if constexpr (std::is_empty_v<V>) {
      return true;
    } else if constexpr (kIsOptional<V> || kIsPointer<V>) {
      return !v || is_empty(*v);
    } else {
      return false;
    }
  };

  auto impl = [&]<typename T>(this auto& self, const T& value) -> void {
    static_assert(kIsWritable<T, ObjectFormat, A, Sink>,
                  "Type is not writable");

    if constexpr (detail::HasWriteOverload<Sink, ObjectFormat, T, A>) {
      SerdeWrite(detail::Context<ObjectFormat, Sink*, A, true>{&b, arg}, value);
    } else if constexpr (kIsNullable<T>) {
      if constexpr (!std::is_empty_v<T>) {
        if (value) {
          self(*value);
          return;
        }
      }
      b.WriteNull();
    } else if constexpr (kIsVariant<T>) {
      b.OnListBegin();
      self(value.index());
      b.OnSeparator();
      std::visit([&](const auto& v) { self(v); }, value);
      b.OnListEnd();
    } else if constexpr (detail::IsMap<T>) {
      b.OnObjectBegin();
      bool first = true;
      for (auto& [k, v] : value) {
        if (!std::exchange(first, false)) {
          b.OnSeparator();
        }
        using Key = std::remove_cvref_t<decltype(k)>;
        if constexpr (kIsString<Key>) {
          b.OnPropertyBegin(std::string_view{k});
        } else if constexpr (std::is_enum_v<Key>) {
          b.OnPropertyBegin(magic_enum::enum_name(k));
        } else {
          static_assert(std::is_integral_v<Key>,
                        "WriteObject: only string/enum/integral map keys are "
                        "supported");
          b.OnPropertyBegin(absl::AlphaNum(k).Piece());
        }
        self(v);
      }
      b.OnObjectEnd();
    } else if constexpr (detail::IsRange<T>) {
      b.OnListBegin();
      bool first = true;
      for (const auto& v : value) {
        if (!std::exchange(first, false)) {
          b.OnSeparator();
        }
        self(v);
      }
      b.OnListEnd();
    } else if constexpr (kIsTuple<T>) {
      b.OnListBegin();
      bool first = true;
      std::apply(
        [&](const auto&... args) {
          auto emit = [&](const auto& arg_value) {
            if (!std::exchange(first, false)) {
              b.OnSeparator();
            }
            self(arg_value);
          };
          (emit(args), ...);
        },
        value);
      b.OnListEnd();
    } else if constexpr (std::is_enum_v<T>) {
      const auto name = magic_enum::enum_name(value);
      if (name.empty()) [[unlikely]] {
        detail::ThrowInvalidEnum<T>(
          static_cast<int64_t>(std::to_underlying(value)));
      }
      detail::WriteString(b, name);
    } else if constexpr (std::is_aggregate_v<T>) {
      b.OnObjectBegin();
      bool first = true;
      boost::pfr::for_each_field_with_name(
        value, [&]<typename FV>(std::string_view name, const FV& fv) {
          if (is_empty(fv)) {
            return;
          }
          if (!std::exchange(first, false)) {
            b.OnSeparator();
          }
          b.OnPropertyBegin(name);
          self(fv);
        });
      b.OnObjectEnd();
    } else if constexpr (std::is_same_v<T, bool>) {
      b.WriteValue(value);
    } else if constexpr (std::is_arithmetic_v<T>) {
      static_assert(detail::kIsSerializableArithmetic<T>);
      if constexpr (std::is_floating_point_v<T>) {
        b.WriteValue(static_cast<double>(value));
      } else if constexpr (std::is_signed_v<T>) {
        b.WriteValue(static_cast<int64_t>(value));
      } else {
        b.WriteValue(static_cast<uint64_t>(value));
      }
    } else if constexpr (kIsString<T>) {
      detail::WriteString(
        b, std::string_view{reinterpret_cast<const char*>(value.data()),
                            value.size()});
    } else {
      static_assert(false, "Other types are not supported");
    }
  };

  impl(in);
}

}  // namespace irs::utils
