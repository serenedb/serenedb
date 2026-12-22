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

#include "server/function/ai/chat.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <simdjson.h>

#include <cmath>
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include <tuple>

#include "server/function/ai/common.hpp"
#include "iresearch/utils/json/builder.hpp"

namespace sdb::connector::ai {
namespace {

constexpr int32_t kDefaultMaxTokens = 1024;

std::string StrictJsonSchemaOf(std::string_view name,
                               std::string_view properties,
                               const auto& required) {
  return absl::StrCat(
    R"({"type":"json_schema","json_schema":{"name":)", ToJson(name),
    R"(,"strict":true,"schema":{"type":"object","properties":)", properties,
    R"(,"required":)", JsonArray(required),
    R"(,"additionalProperties":false}}})");
}

}  // namespace

void AddChatOptions(duckdb::FunctionSignature& signature) {
  AddOption(signature, "model", duckdb::LogicalType::VARCHAR);
  AddOption(signature, "secret_name", duckdb::LogicalType::VARCHAR);
  AddOption(signature, "temperature", duckdb::LogicalType::DOUBLE);
  AddOption(signature, "max_tokens", duckdb::LogicalType::INTEGER);
}

ChatConfig BindChat(const duckdb::BindFunctionInput& input, bool superuser,
                    std::string_view fn, duckdb::idx_t options,
                    double default_temperature, EndpointRef& endpoint) {
  endpoint = {
    .fn = std::string{fn},
    .api = &kChatApi,
    .secret_name = FoldString(input, options + 1, fn, "secret_name"),
    .model = FoldString(input, options, fn, "model"),
    .superuser = superuser,
  };
  const auto temperature = FoldArgument(input, options + 2, fn, "temperature");
  const auto max_tokens = FoldArgument(input, options + 3, fn, "max_tokens");
  LoadEndpoint(input.GetClientContext(), endpoint);
  ChatConfig chat{
    .temperature =
      temperature ? temperature->GetValue<double>() : default_temperature,
    .max_tokens =
      max_tokens ? max_tokens->GetValue<int32_t>() : kDefaultMaxTokens,
  };
  if (!std::isfinite(chat.temperature) || chat.temperature < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(fn, ": \"temperature\" must be a non-negative number"));
  }
  if (chat.max_tokens <= 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(fn, ": \"max_tokens\" must be a positive integer"));
  }
  return chat;
}

std::string StrictJsonSchema(std::string_view name, std::string_view properties,
                             std::span<const std::string> required) {
  return StrictJsonSchemaOf(name, properties, required);
}

std::string StrictJsonSchema(std::string_view name, std::string_view key,
                             std::string_view type) {
  const std::string_view required[] = {key};
  return StrictJsonSchemaOf(
    name, absl::StrCat("{", ToJson(key), ":", type, "}"), required);
}

ChatTemplate MakeChatTemplate(std::string_view model, const ChatConfig& cfg,
                              std::string_view system) {
  sdb::utils::JsonBuilder prefix(128 + model.size() + system.size());
  prefix.AppendRaw(R"({"model":)");
  prefix.AppendQuoted(model);
  prefix.AppendRaw(R"(,"messages":[{"role":"system","content":)");
  prefix.AppendQuoted(system);
  prefix.AppendRaw(R"(},{"role":"user","content":)");

  sdb::utils::JsonBuilder suffix(128 + cfg.response_format.size());
  suffix.AppendRaw(R"(}],"temperature":)");
  suffix.Append(cfg.temperature);
  suffix.AppendRaw(R"(,"max_tokens":)");
  suffix.Append(cfg.max_tokens);
  if (!cfg.response_format.empty()) {
    suffix.AppendRaw(R"(,"response_format":)");
    suffix.AppendRaw(cfg.response_format);
  }
  suffix.AppendRaw("}");
  return {
    .prefix = std::string{prefix.View()},
    .suffix = std::string{suffix.View()},
  };
}

std::string BuildChatBody(const ChatTemplate& chat, std::string_view user) {
  sdb::utils::JsonBuilder builder(chat.prefix.size() + chat.suffix.size() +
                                  user.size() + 16);
  builder.AppendRaw(chat.prefix);
  builder.AppendQuoted(user);
  builder.AppendRaw(chat.suffix);
  return std::string{builder.View()};
}

std::string Chat(std::string_view fn, simdjson::ondemand::object& reply,
                 std::string_view raw, int32_t max_tokens) {
  simdjson::ondemand::object choice;
  if (reply["choices"].at(0).get_object().get(choice) != simdjson::SUCCESS) {
    ThrowBadReply(fn, "chat completion response has no 'choices'", raw);
  }
  std::string_view content;
  std::string_view refusal;
  if (simdjson::ondemand::object message;
      choice["message"].get_object().get(message) == simdjson::SUCCESS) {
    std::ignore = message["content"].get_string().get(content);
    std::ignore = message["refusal"].get_string().get(refusal);
  }
  std::string_view finish;
  if (!refusal.empty()) {
    content = refusal;
    finish = "refusal";
  } else {
    std::ignore = choice["finish_reason"].get_string().get(finish);
  }
  if (finish == "length") {
    ThrowRowError(absl::StrCat(fn, ": model reply was cut off at max_tokens (",
                               max_tokens, ")"));
  }
  if (finish == "refusal" || finish == "content_filter") {
    ThrowBadReply(fn,
                  absl::StrCat("provider withheld or filtered the reply "
                               "(finish_reason '",
                               finish, "')"),
                  content);
  }
  if (finish == "tool_calls" || finish == "function_call") {
    ThrowRowError(absl::StrCat(fn, ": model stopped to call a tool (",
                               "finish_reason '", finish,
                               "') instead of answering"));
  }
  return std::string{absl::StripAsciiWhitespace(content)};
}

}  // namespace sdb::connector::ai
