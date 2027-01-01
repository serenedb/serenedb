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

#include <bit>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/io/buffer/storage_block_prefetch.hpp"
#include "iresearch/io/cache/validation_mode.hpp"
#include "iresearch/io/files/sync_mode.hpp"
#include "iresearch/parallel/thread_pin_mode.hpp"
#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "iresearch/utils/string/fixed_string.hpp"

namespace duckdb {

struct Settings {
  template<typename Setting, typename Source>
  static Setting::RETURN_TYPE Get(const Source& source) {
    using Type = Setting::RETURN_TYPE;
    const auto& stored = Find(source, Setting::SettingIndex);
    if constexpr (std::is_same_v<Type, std::string>) {
      return stored.value.IsNull() ? std::string{Setting::DefaultValue}
                                   : StringValue::Get(stored.value);
    } else if constexpr (std::is_same_v<Type, double>) {
      return std::bit_cast<double>(stored.number);
    } else {
      return static_cast<Type>(stored.number);
    }
  }

  template<irs::utils::detail::FixedString Name, typename T, typename Source>
  static T Get(const Source& source) {
    static const auto kIndex = IndexOf(Name);
    const auto& stored = Find(source, kIndex);
    if constexpr (std::is_same_v<T, std::string>) {
      return StringValue::Get(stored.value);
    } else if constexpr (std::is_same_v<T, double>) {
      return std::bit_cast<double>(stored.number);
    } else {
      return static_cast<T>(stored.number);
    }
  }

  static uint32_t IndexOf(std::string_view name);
  static const StoredSetting& Find(const RuntimeConfig& config, uint32_t index);
  static const StoredSetting& Find(const ClientContext& context,
                                   uint32_t index);

  template<typename... Parts>
  [[noreturn]] static void ThrowInvalid(const Parts&... message) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(message...));
  }
  [[noreturn]] static void ThrowInvalidValue(std::string_view name,
                                             std::string_view text,
                                             std::string_view hint = {});
  [[noreturn]] static void ThrowNotOneOf(
    std::string_view name, std::string_view text,
    std::span<const std::string_view> values);
};

template<typename E>
E SettingEnum(std::string_view name, std::string_view text) {
  if (const auto result = TryEnumFromString<E>(text)) {
    return *result;
  }
  Settings::ThrowNotOneOf(name, text, magic_enum::enum_names<E>());
}

template<typename T>
uint64_t SettingNumber(std::string_view name, const Value& value) {
  if constexpr (std::is_enum_v<T>) {
    return static_cast<uint64_t>(SettingEnum<T>(name, StringValue::Get(value)));
  } else if constexpr (std::is_same_v<T, double>) {
    return std::bit_cast<uint64_t>(DoubleValue::Get(value));
  } else {
    return static_cast<uint64_t>(value.GetValueUnsafe<T>());
  }
}

#include "iresearch/runtime/settings.gen.inc"

std::vector<ConfigurationOption> LibrarySettings();

}  // namespace duckdb
