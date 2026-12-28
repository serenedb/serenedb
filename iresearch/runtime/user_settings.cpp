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

#include "iresearch/runtime/user_settings.hpp"

#include <absl/algorithm/container.h>

#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace duckdb {
namespace {

const ConfigurationOption& OptionAt(uint32_t index) {
  return RuntimeConfig::GetOptions()[index];
}

StoredSetting Typed(const ConfigurationOption& option, Value value) {
  if (value.IsNull()) {
    return {Value{option.type}, option.initial.number};
  }
  if (value.type() != option.type) {
    value = value.DefaultCastAs(option.type);
  }
  const auto number = option.number ? option.number(option.name, value) : 0;
  return {std::move(value), number};
}

}  // namespace

GlobalUserSettings::GlobalUserSettings()
  : _current(RuntimeConfig::GetOptions().size()), _used(_current.size()) {
  SDB_ASSERT(_current.size() <= kMaxSettings);
  for (const auto& option : RuntimeConfig::GetOptions()) {
    _current[option.index].store(&option.initial, std::memory_order_relaxed);
  }
}

bool GlobalUserSettings::IsSet(uint32_t index) const noexcept {
  return &Get(index) != &OptionAt(index).initial;
}

void GlobalUserSettings::Publish(uint32_t index, const StoredSetting& value) {
  _current[index].store(&value, std::memory_order_release);
  _version.fetch_add(1, std::memory_order_release);
}

void GlobalUserSettings::Set(uint32_t index, Value value) {
  auto typed = Typed(OptionAt(index), std::move(value));
  absl::MutexLock lock{_mutex};
  auto& used = _used[index];
  const auto same = absl::c_find_if(used, [&](const StoredSetting& before) {
    return Value::NotDistinctFrom(before.value, typed.value);
  });
  Publish(index,
          same != used.end() ? *same : used.emplace_front(std::move(typed)));
}

void GlobalUserSettings::Clear(uint32_t index) {
  absl::MutexLock lock{_mutex};
  Publish(index, OptionAt(index).initial);
}

void LocalUserSettings::Set(uint32_t index, Value value) {
  auto typed = Typed(OptionAt(index), std::move(value));
  const auto rank = Rank(index);
  if (IsSet(index)) {
    _values[rank] = std::move(typed);
    return;
  }
  _values.insert(_values.begin() + rank, std::move(typed));
  _set[index / kBits] |= uint64_t{1} << (index % kBits);
}

void LocalUserSettings::Clear(uint32_t index) {
  if (!IsSet(index)) {
    return;
  }
  _values.erase(_values.begin() + Rank(index));
  _set[index / kBits] &= ~(uint64_t{1} << (index % kBits));
}

}  // namespace duckdb
