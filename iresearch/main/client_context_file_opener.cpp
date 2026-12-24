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

#include "iresearch/main/client_context_file_opener.hpp"

#include "iresearch/common/file_opener.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

Logger& ClientContextFileOpener::GetLogger() const {
  return context.GetLogger();
}

SettingLookupResult ClientContextFileOpener::TryGetCurrentSetting(
  const Identifier& key, Value& result) {
  return context.TryGetFileSetting(key, result);
}

optional_ptr<ClientContext> FileOpener::TryGetClientContext(
  optional_ptr<FileOpener> opener) {
  return opener ? opener->TryGetClientContext() : nullptr;
}

SettingLookupResult FileOpener::TryGetCurrentSetting(
  optional_ptr<FileOpener> opener, const Identifier& key, Value& result) {
  return opener ? opener->TryGetCurrentSetting(key, result)
                : SettingLookupResult{};
}

SettingLookupResult FileOpener::TryGetCurrentSetting(
  optional_ptr<FileOpener> opener, const Identifier& key, Value& result,
  FileOpenerInfo& info) {
  return opener ? opener->TryGetCurrentSetting(key, result, info)
                : SettingLookupResult{};
}

SettingLookupResult FileOpener::TryGetCurrentSetting(const Identifier& key,
                                                     Value& result,
                                                     FileOpenerInfo& info) {
  return TryGetCurrentSetting(key, result);
}

}  // namespace duckdb
