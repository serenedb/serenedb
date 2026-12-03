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

#include <simdjson.h>

#include <cstdint>
#include <duckdb/common/unique_ptr.hpp>
#include <iresearch/utils/default_init_allocator.hpp>
#include <span>
#include <string>
#include <string_view>

namespace duckdb {

class ClientContext;
class Expression;
class FunctionSignature;

}  // namespace duckdb
namespace sdb::connector::ai {

struct EndpointRef;

struct ChatConfig {
  double temperature = 0;
  int32_t max_tokens = 0;
  std::string response_format;

  bool operator==(const ChatConfig&) const = default;
};

struct ChatTemplate {
  std::string prefix;
  std::string suffix;
};

void AddChatOptions(duckdb::FunctionSignature& signature);

ChatConfig BindChat(duckdb::ClientContext& context, std::string_view fn,
                    std::span<duckdb::unique_ptr<duckdb::Expression>> options,
                    double default_temperature, EndpointRef& endpoint);

std::string StrictJsonSchema(std::string_view name, std::string_view properties,
                             std::span<const std::string> required);

std::string StrictJsonSchema(std::string_view name, std::string_view key,
                             std::string_view type);

ChatTemplate MakeChatTemplate(std::string_view model, const ChatConfig& cfg,
                              std::string_view system);

irs::TrackedScratchVector<char> BuildChatBody(const ChatTemplate& chat,
                                              std::string_view user,
                                              irs::TrackedAllocator<> alloc);

std::string_view Chat(std::string_view fn, simdjson::ondemand::object& reply,
                      std::string_view raw, int32_t max_tokens);

}  // namespace sdb::connector::ai
