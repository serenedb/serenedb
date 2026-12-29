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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cassert>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"

namespace sdb::pg {

void CheckPositiveInt(std::string_view name, int value);
void CheckNonNegativeInt(std::string_view name, int value);

struct OptionInfo {
  enum class Type : uint8_t {
    String,
    Boolean,
    Integer,
    Double,
    Character,
    StringList,
    Lambda,
  };

  template<typename T>
  struct RequiredTag {};

  struct ListTag {};
  struct RequiredListTag {};
  struct LambdaTag {};

  template<typename T>
  static consteval Type GetType() {
    if constexpr (std::is_same_v<T, std::string_view>) {
      return Type::String;
    } else if constexpr (std::is_same_v<T, int>) {
      return Type::Integer;
    } else if constexpr (std::is_same_v<T, bool>) {
      return Type::Boolean;
    } else if constexpr (std::is_same_v<T, double>) {
      return Type::Double;
    } else if constexpr (std::is_same_v<T, char>) {
      return Type::Character;
    } else {
      static_assert(false);
    }
  }

  using DefaultValue =
    std::variant<std::monostate, std::string_view, bool, int, double, char>;

  using ConstraintFunction = std::variant<
    std::monostate, void (*)(std::string_view, std::string_view),
    void (*)(std::string_view, bool), void (*)(std::string_view, int),
    void (*)(std::string_view, double), void (*)(std::string_view, char)>;

  bool operator==(std::string_view option_name) const {
    return name == option_name;
  }

  std::string_view name;
  Type type;
  std::string_view description;

  DefaultValue default_value = std::monostate{};

  ConstraintFunction constraint = std::monostate{};

  template<typename T>
  consteval OptionInfo(std::string_view name, RequiredTag<T>,
                       std::string_view desc,
                       void (*constraint_fn)(std::string_view, T) = nullptr)
    : name{name}, type{GetType<T>()}, description{desc} {
    if (constraint_fn) {
      constraint = constraint_fn;
    }
  }

  template<typename T>
  consteval OptionInfo(std::string_view name, T default_value,
                       std::string_view desc,
                       void (*constraint_fn)(std::string_view, T) = nullptr)
    : name{name},
      type{GetType<T>()},
      description{desc},
      default_value{default_value} {
    if (constraint_fn) {
      constraint = constraint_fn;
    }
  }

  consteval OptionInfo(std::string_view name, ListTag, std::string_view desc)
    : name{name},
      type{Type::StringList},
      description{desc},
      default_value{std::string_view{}} {}

  consteval OptionInfo(std::string_view name, RequiredListTag,
                       std::string_view desc)
    : name{name}, type{Type::StringList}, description{desc} {}

  consteval OptionInfo(std::string_view name, LambdaTag, std::string_view desc)
    : name{name},
      type{Type::Lambda},
      description{desc},
      default_value{std::string_view{}} {}

  bool IsRequired() const {
    return std::holds_alternative<std::monostate>(default_value);
  }

  template<typename T>
  constexpr T GetDefaultValue() const {
    SDB_ASSERT(!IsRequired());
    if constexpr (std::is_same_v<T, std::string>) {
      // Default values are stored as string_view (compile-time literals); copy
      // to string.
      SDB_ASSERT(std::holds_alternative<std::string_view>(default_value));
      return std::string{std::get<std::string_view>(default_value)};
    } else {
      SDB_ASSERT(std::holds_alternative<T>(default_value));
      return std::get<T>(default_value);
    }
  }

  template<Type V>
  using CppType = std::conditional_t<
    V == Type::String || V == Type::StringList || V == Type::Lambda,
    std::string,
    std::conditional_t<
      V == Type::Boolean, bool,
      std::conditional_t<V == Type::Integer, int,
                         std::conditional_t<V == Type::Double, double, char>>>>;

  constexpr std::string_view TypeName() const {
    switch (type) {
      case Type::String:
        return "string";
      case Type::Boolean:
        return "boolean";
      case Type::Integer:
        return "integer";
      case Type::Double:
        return "double";
      case Type::Character:
        return "character";
      case Type::StringList:
        return "list";
      case Type::Lambda:
        return "lambda";
    }
  }

  std::string ErrorMessage(std::string_view operation,
                           std::string_view raw_value) const {
    switch (type) {
      case Type::Boolean:
      case Type::Integer:
      case Type::Double:
        return absl::StrCat("invalid value for ", operation, " parameter \"",
                            name, "\": \"", raw_value, "\"");
      case Type::Character:
        return absl::StrCat(operation, " ", name,
                            " must be a single one-byte character");
      case Type::String:
      case Type::StringList:
        return absl::StrCat(operation, " ", name, " must be a string");
      case Type::Lambda:
        return absl::StrCat(operation, " ", name, " must be a lambda");
    }
  }
};

[[noreturn]] void ThrowInvalidOptionValue(const OptionInfo& option);

template<typename Enum>
void CheckEnumValue(std::string_view value, const OptionInfo& option) {
  if (!magic_enum::enum_cast<Enum>(value, magic_enum::case_insensitive)) {
    ThrowInvalidOptionValue(option);
  }
}

enum class TemplateKind : uint8_t {
  Tokenizer,
  Wrapper,
  Composite,
  Features,
};

enum class TemplateInput : uint8_t {
  Text,
  Json,
  JsonOrGeometry,
};

struct OptionGroup {
  std::string_view name;
  std::span<const OptionInfo> options;     // leaf options in this group
  std::span<const OptionGroup> subgroups;  // nested groups
  std::string_view function = {};
  TemplateKind kind = TemplateKind::Tokenizer;
  TemplateInput input = TemplateInput::Text;

  std::vector<OptionInfo> FlatOptions() const {
    std::vector<OptionInfo> result;
    CollectOptions(result);
    return result;
  }

  std::vector<std::string_view> FlatNames() const {
    return FlatOptions() | std::views::transform(&OptionInfo::name) |
           std::ranges::to<std::vector>();
  }

  void VisitOptions(auto&& visit) const {
    for (const auto& opt : options) {
      visit(opt);
    }
    for (const auto& group : subgroups) {
      group.VisitOptions(visit);
    }
  }

 private:
  void CollectOptions(std::vector<OptionInfo>& result) const {
    result.insert(result.end(), options.begin(), options.end());
    for (const auto& subgroup : subgroups) {
      subgroup.CollectOptions(result);
    }
  }
};

std::string FormatHelp(const OptionGroup& group);

std::string_view FindClosestName(std::span<const std::string_view> known_names,
                                 std::string_view name);

}  // namespace sdb::pg
