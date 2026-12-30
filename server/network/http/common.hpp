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

#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/utils/containers/message_buffer.hpp"
#include "server/network/http/status.hpp"

namespace sdb::network::http {

inline constexpr std::string_view kJsonContentType = "application/json";

// Elasticsearch's default http.max_content_length (100mb):
// https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/networking-settings
inline constexpr uint64_t kEsMaxBodyBytes = uint64_t{100} << 20;
inline constexpr uint64_t kOtelMaxBodyBytes = uint64_t{100} << 20;
// MCP TypeScript SDK's MAXIMUM_MESSAGE_SIZE for Streamable HTTP (4mb):
// https://github.com/modelcontextprotocol/typescript-sdk/blob/1.20.0/src/server/streamableHttp.ts
inline constexpr uint64_t kMcpMaxBodyBytes = uint64_t{4} << 20;

// Flattens a request-body view (chunks pinned in the recv channel) into one
// string for parsers that need contiguous bytes (simdjson padded input).
// `padding` zero bytes follow the body in the returned string.
std::string FlattenBody(const message::SequenceView& body, size_t padding = 0);

}  // namespace sdb::network::http
