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

#include "network/http/es/parameters.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <array>
#include <cstdint>
#include <iresearch/utils/system_compiler.hpp>
#include <span>
#include <string>
#include <string_view>

#include "network/http/es/common.hpp"

namespace sdb::network::http::es {
namespace {

enum class Check : uint8_t {
  Any,
  Flag,
  Boolean,  // a flag that needs its value
  Off,
  Refresh,
  Time,
  Shards,
  Json,
  CatFormat,
  Completion,
  Slices,
  Throttle,
  Unsupported,
};

struct Parameter {
  std::string_view name;
  Check check = Check::Any;
};

constexpr auto kCommon = std::to_array<Parameter>({
  {"error_trace", Check::Flag},
  {"filter_path"},
  {"human", Check::Flag},
  {"pretty", Check::Flag},
  {"source", Check::Unsupported},
  {"source_content_type", Check::Unsupported},
});

constexpr auto kBulk = std::to_array<Parameter>({
  {"_source"},
  {"_source_excludes"},
  {"_source_includes"},
  {"format", Check::Json},
  {"include_source_on_error", Check::Flag},
  {"list_executed_pipelines", Check::Flag},
  {"pipeline"},
  {"refresh", Check::Refresh},
  {"require_alias", Check::Flag},
  {"require_data_stream", Check::Off},
  {"routing"},
  {"timeout", Check::Time},
  {"wait_for_active_shards", Check::Shards},
});

constexpr auto kIndexDoc = std::to_array<Parameter>({
  {"format", Check::Json},
  {"if_primary_term"},
  {"if_seq_no"},
  {"include_source_on_error", Check::Flag},
  {"op_type"},
  {"pipeline"},
  {"refresh", Check::Refresh},
  {"require_alias", Check::Flag},
  {"require_data_stream", Check::Off},
  {"routing"},
  {"timeout", Check::Time},
  {"version"},
  {"version_type"},
  {"wait_for_active_shards", Check::Shards},
});

constexpr auto kDeleteDoc = std::to_array<Parameter>({
  {"format", Check::Json},
  {"if_primary_term"},
  {"if_seq_no"},
  {"refresh", Check::Refresh},
  {"routing"},
  {"timeout", Check::Time},
  {"version"},
  {"version_type"},
  {"wait_for_active_shards", Check::Shards},
});

constexpr auto kUpdateDoc = std::to_array<Parameter>({
  {"_source"},
  {"_source_excludes"},
  {"_source_includes"},
  {"format", Check::Json},
  {"if_primary_term"},
  {"if_seq_no"},
  {"include_source_on_error", Check::Flag},
  {"lang"},
  {"refresh", Check::Refresh},
  {"require_alias", Check::Flag},
  {"retry_on_conflict"},
  {"routing"},
  {"timeout", Check::Time},
  {"wait_for_active_shards", Check::Shards},
});

constexpr auto kReadDoc = std::to_array<Parameter>({
  {"_source"},
  {"_source_exclude_vectors", Check::Flag},
  {"_source_excludes"},
  {"_source_includes"},
  {"format", Check::Json},
  {"preference"},
  {"realtime", Check::Flag},
  {"refresh", Check::Flag},
  {"routing"},
  {"stored_fields"},
  {"version", Check::Unsupported},
  {"version_type"},
});

constexpr auto kReadSource = std::to_array<Parameter>({
  {"_source"},
  {"_source_exclude_vectors", Check::Flag},
  {"_source_excludes"},
  {"_source_includes"},
  {"format", Check::Json},
  {"preference"},
  {"realtime", Check::Flag},
  {"refresh", Check::Flag},
  {"routing"},
  {"version", Check::Unsupported},
  {"version_type"},
});

constexpr auto kMget = std::to_array<Parameter>({
  {"_source"},
  {"_source_excludes"},
  {"_source_includes"},
  {"format", Check::Json},
  {"preference"},
  {"realtime", Check::Flag},
  {"refresh", Check::Flag},
  {"routing"},
  {"stored_fields"},
});

constexpr auto kSearch = std::to_array<Parameter>({
  {"_source"},
  {"_source_exclude_vectors", Check::Flag},
  {"_source_excludes"},
  {"_source_includes"},
  {"allow_no_indices", Check::Boolean},
  {"allow_partial_search_results", Check::Flag},
  {"analyze_wildcard", Check::Flag},
  {"analyzer"},
  {"batched_reduce_size"},
  {"ccs_minimize_roundtrips", Check::Flag},
  {"default_operator"},
  {"df"},
  {"docvalue_fields"},
  {"expand_wildcards"},
  {"explain", Check::Flag},
  {"format", Check::Json},
  {"from"},
  {"ignore_throttled", Check::Flag},
  {"ignore_unavailable", Check::Boolean},
  {"include_named_queries_score", Check::Flag},
  {"lenient", Check::Flag},
  {"max_concurrent_shard_requests"},
  {"pre_filter_shard_size"},
  {"preference"},
  {"q"},
  {"request_cache", Check::Flag},
  {"rest_total_hits_as_int", Check::Flag},
  {"routing"},
  {"scroll", Check::Time},
  {"search_type"},
  {"seq_no_primary_term", Check::Off},
  {"size"},
  {"sort"},
  {"stats"},
  {"stored_fields"},
  {"suggest_field", Check::Unsupported},
  {"suggest_mode", Check::Unsupported},
  {"suggest_size", Check::Unsupported},
  {"suggest_text", Check::Unsupported},
  {"terminate_after", Check::Unsupported},
  {"timeout", Check::Time},
  {"track_scores", Check::Off},
  {"track_total_hits"},
  {"typed_keys", Check::Flag},
  {"version", Check::Off},
});

constexpr auto kMsearch = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"ccs_minimize_roundtrips", Check::Flag},
  {"expand_wildcards"},
  {"format", Check::Json},
  {"ignore_throttled", Check::Flag},
  {"ignore_unavailable", Check::Boolean},
  {"include_named_queries_score", Check::Flag},
  {"max_concurrent_searches"},
  {"max_concurrent_shard_requests"},
  {"pre_filter_shard_size"},
  {"rest_total_hits_as_int", Check::Flag},
  {"routing"},
  {"search_type"},
  {"typed_keys", Check::Flag},
});

constexpr auto kDeleteByQuery = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"analyze_wildcard", Check::Flag},
  {"analyzer"},
  {"conflicts"},
  {"default_operator"},
  {"df"},
  {"expand_wildcards"},
  {"format", Check::Json},
  {"from", Check::Unsupported},
  {"ignore_unavailable", Check::Boolean},
  {"lenient", Check::Flag},
  {"max_docs"},
  {"preference"},
  {"q"},
  {"refresh"},
  {"request_cache", Check::Flag},
  {"requests_per_second", Check::Throttle},
  {"routing", Check::Unsupported},
  {"scroll", Check::Time},
  {"scroll_size"},
  {"search_timeout", Check::Time},
  {"search_type"},
  {"slices", Check::Slices},
  {"sort", Check::Unsupported},
  {"stats"},
  {"terminate_after", Check::Unsupported},
  {"timeout", Check::Time},
  {"version", Check::Unsupported},
  {"wait_for_active_shards", Check::Shards},
  {"wait_for_completion", Check::Completion},
});

constexpr auto kUpdateByQuery = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"analyze_wildcard", Check::Flag},
  {"analyzer"},
  {"conflicts"},
  {"default_operator"},
  {"df"},
  {"expand_wildcards"},
  {"format", Check::Json},
  {"from", Check::Unsupported},
  {"ignore_unavailable", Check::Boolean},
  {"lenient", Check::Flag},
  {"max_docs"},
  {"pipeline", Check::Unsupported},
  {"preference"},
  {"q"},
  {"refresh"},
  {"request_cache", Check::Flag},
  {"requests_per_second", Check::Throttle},
  {"routing", Check::Unsupported},
  {"scroll", Check::Time},
  {"scroll_size"},
  {"search_timeout", Check::Time},
  {"search_type"},
  {"slices", Check::Slices},
  {"sort", Check::Unsupported},
  {"stats"},
  {"terminate_after", Check::Unsupported},
  {"timeout", Check::Time},
  {"version", Check::Unsupported},
  {"wait_for_active_shards", Check::Shards},
  {"wait_for_completion", Check::Completion},
});

constexpr auto kReindex = std::to_array<Parameter>({
  {"max_docs"},
  {"refresh"},
  {"requests_per_second", Check::Throttle},
  {"require_alias", Check::Boolean},
  {"scroll", Check::Time},
  {"slices", Check::Slices},
  {"timeout", Check::Time},
  {"wait_for_active_shards", Check::Shards},
  {"wait_for_completion", Check::Completion},
});

constexpr auto kScroll = std::to_array<Parameter>({
  {"format", Check::Json},
  {"rest_total_hits_as_int", Check::Flag},
  {"scroll", Check::Time},
  {"scroll_id"},
});

constexpr auto kCount = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"analyze_wildcard", Check::Flag},
  {"analyzer"},
  {"default_operator"},
  {"df"},
  {"expand_wildcards"},
  {"format", Check::Json},
  {"ignore_throttled", Check::Flag},
  {"ignore_unavailable", Check::Boolean},
  {"lenient", Check::Flag},
  {"min_score"},
  {"preference"},
  {"q"},
  {"routing"},
  {"stats"},
  {"terminate_after", Check::Unsupported},
});

constexpr auto kExplain = std::to_array<Parameter>({
  {"_source", Check::Unsupported},
  {"_source_excludes", Check::Unsupported},
  {"_source_includes", Check::Unsupported},
  {"analyze_wildcard", Check::Flag},
  {"analyzer"},
  {"default_operator"},
  {"df"},
  {"format", Check::Json},
  {"lenient", Check::Flag},
  {"preference"},
  {"q"},
  {"routing"},
  {"stored_fields", Check::Unsupported},
});

constexpr auto kCreateIndex = std::to_array<Parameter>({
  {"format", Check::Json},
  {"master_timeout", Check::Time},
  {"timeout", Check::Time},
  {"wait_for_active_shards", Check::Shards},
});

constexpr auto kPutMapping = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"expand_wildcards"},
  {"format", Check::Json},
  {"ignore_unavailable", Check::Boolean},
  {"master_timeout", Check::Time},
  {"timeout", Check::Time},
  {"write_index_only", Check::Flag},
});

constexpr auto kPutSettings = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"expand_wildcards"},
  {"flat_settings", Check::Flag},
  {"format", Check::Json},
  {"ignore_unavailable", Check::Boolean},
  {"master_timeout", Check::Time},
  {"preserve_existing", Check::Flag},
  {"reopen", Check::Off},
  {"timeout", Check::Time},
});

constexpr auto kIndex = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"expand_wildcards"},
  {"features"},
  {"flat_settings", Check::Flag},
  {"format", Check::Json},
  {"ignore_unavailable", Check::Boolean},
  {"include_defaults", Check::Flag},
  {"local", Check::Flag},
  {"master_timeout", Check::Time},
  {"timeout", Check::Time},
});

constexpr auto kRefresh = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"expand_wildcards"},
  {"format", Check::Json},
  {"ignore_unavailable", Check::Boolean},
});

constexpr auto kGetAlias = std::to_array<Parameter>({
  {"allow_no_indices", Check::Boolean},
  {"expand_wildcards"},
  {"format", Check::Json},
  {"ignore_unavailable", Check::Boolean},
  {"master_timeout", Check::Time},
});

constexpr auto kChangeAlias = std::to_array<Parameter>({
  {"format", Check::Json},
  {"master_timeout", Check::Time},
  {"timeout", Check::Time},
});

constexpr auto kCat = std::to_array<Parameter>({
  {"bytes"},
  {"expand_wildcards"},
  {"format", Check::CatFormat},
  {"h"},
  {"health", Check::Unsupported},
  {"help", Check::Off},
  {"include_unloaded_segments", Check::Flag},
  {"master_timeout", Check::Time},
  {"pri", Check::Flag},
  {"s", Check::Unsupported},
  {"time"},
  {"v", Check::Flag},
});

// Empty for the endpoints whose answers are fixed.
std::span<const Parameter> Parameters(Endpoint endpoint) {
  switch (endpoint) {
    case Endpoint::Bulk:
      return kBulk;
    case Endpoint::Doc:
    case Endpoint::CreateDoc:
      return kIndexDoc;
    case Endpoint::DeleteDoc:
      return kDeleteDoc;
    case Endpoint::UpdateDoc:
      return kUpdateDoc;
    case Endpoint::GetDoc:
    case Endpoint::ExistsDoc:
      return kReadDoc;
    case Endpoint::GetSource:
      return kReadSource;
    case Endpoint::Mget:
      return kMget;
    case Endpoint::Search:
      return kSearch;
    case Endpoint::Msearch:
      return kMsearch;
    case Endpoint::DeleteByQuery:
      return kDeleteByQuery;
    case Endpoint::UpdateByQuery:
      return kUpdateByQuery;
    case Endpoint::Reindex:
      return kReindex;
    case Endpoint::Scroll:
      return kScroll;
    case Endpoint::Count:
      return kCount;
    case Endpoint::Explain:
      return kExplain;
    case Endpoint::CreateIndex:
      return kCreateIndex;
    case Endpoint::PutMapping:
      return kPutMapping;
    case Endpoint::DeleteIndex:
    case Endpoint::IndexExists:
    case Endpoint::IndexInfo:
    case Endpoint::Mapping:
    case Endpoint::GetSettings:
      return kIndex;
    case Endpoint::PutSettings:
      return kPutSettings;
    case Endpoint::Refresh:
      return kRefresh;
    case Endpoint::GetAlias:
      return kGetAlias;
    case Endpoint::PutAlias:
    case Endpoint::DeleteAlias:
    case Endpoint::UpdateAliases:
      return kChangeAlias;
    case Endpoint::CatIndices:
    case Endpoint::CatCount:
      return kCat;
    case Endpoint::Root:
    case Endpoint::Health:
    case Endpoint::Authenticate:
    case Endpoint::NodesStats:
    case Endpoint::ClusterSettings:
    case Endpoint::IndexStats:
    case Endpoint::ForceMerge:
    case Endpoint::ClearScroll:
      return {};
  }
  SDB_UNREACHABLE();
}

bool IsFlag(std::string_view value) {
  return value.empty() || value == "true" || value == "false";
}

std::string NotSupported(std::string_view name) {
  return absl::StrCat("request parameter [", name, "] is not supported yet");
}

}  // namespace

std::expected<double, std::string> ReadTime(std::string_view name,
                                            std::string_view value) {
  if (value == "-1" || value == "0") {
    return value == "0" ? 0 : -1;
  }
  // Every unit but the one of months has any case.
  const auto lower =
    value.ends_with('M') ? std::string{value} : absl::AsciiStrToLower(value);
  std::string_view number = lower;
  constexpr std::pair<std::string_view, double> kUnits[] = {
    {"nanos", 1e-6}, {"micros", 1e-3}, {"ms", 1},     {"s", 1e3},
    {"m", 6e4},      {"h", 3.6e6},     {"d", 8.64e7},
  };
  const auto* const unit = absl::c_find_if(kUnits, [&](const auto& each) {
    return absl::ConsumeSuffix(&number, each.first);
  });
  if (unit == std::end(kUnits)) {
    return std::unexpected{
      absl::StrCat("failed to parse setting [", name, "] with value [", value,
                   "] as a time value: unit is missing or unrecognized")};
  }
  int64_t parsed = 0;
  if (!absl::SimpleAtoi(number, &parsed) || parsed < 0) {
    return std::unexpected{absl::StrCat("failed to parse [", value, "]")};
  }
  return static_cast<double>(parsed) * unit->second;
}

namespace {

std::string ShardsError(std::string_view value) {
  int32_t count = 0;
  if (value == "all") {
    return {};
  }
  if (!absl::SimpleAtoi(value, &count)) {
    return absl::StrCat("cannot parse ActiveShardCount[", value, "]");
  }
  return count < 0 ? "shard count cannot be a negative value" : "";
}

// Empty = the value is fine.
std::string ValueError(const Parameter& parameter, std::string_view value) {
  switch (parameter.check) {
    case Check::Any:
      return {};
    case Check::Boolean:
      if (value.empty()) {
        return absl::StrCat("Could not convert [", parameter.name,
                            "] to boolean");
      }
      [[fallthrough]];
    case Check::Flag:
    case Check::Off:
      if (!IsFlag(value)) {
        return absl::StrCat("Failed to parse value [", value,
                            "] as only [true] or [false] are allowed.");
      }
      return parameter.check != Check::Off || value == "false"
               ? std::string{}
               : NotSupported(parameter.name);
    case Check::Refresh:
      return IsFlag(value) || value == "wait_for"
               ? std::string{}
               : absl::StrCat("Unknown value for refresh: [", value, "].");
    case Check::Time:
      return ReadTime(parameter.name, value).error_or("");
    case Check::Shards:
      return ShardsError(value);
    case Check::Json:
      return value == "json"
               ? std::string{}
               : absl::StrCat("[format] [", value, "] is not supported yet");
    case Check::CatFormat:
      return value == "json" || value == "text"
               ? std::string{}
               : absl::StrCat("[format] [", value, "] is not supported yet");
    case Check::Completion:
      return value.empty() || value == "true" ? std::string{}
                                              : NotSupported(parameter.name);
    case Check::Slices:
      return value == "1" || value == "auto" ? std::string{}
                                             : NotSupported(parameter.name);
    case Check::Throttle: {
      float rate = 0;
      return absl::SimpleAtof(value, &rate) && rate == -1
               ? std::string{}
               : NotSupported(parameter.name);
    }
    case Check::Unsupported:
      return NotSupported(parameter.name);
  }
  SDB_UNREACHABLE();
}

}  // namespace

bool QueryFlag(const HttpRequest& request, std::string_view name,
               bool otherwise) {
  const auto it = absl::c_find_if(
    request.query, [&](const HttpParam& param) { return param.name == name; });
  return it == request.query.end() ? otherwise : it->value != "false";
}

bool RefusesParameters(Endpoint endpoint, const HttpRequest& request,
                       HttpResponseWriter& writer) {
  if (request.query.empty()) {
    return false;
  }
  const auto known = Parameters(endpoint);
  if (known.empty()) {
    return false;
  }
  for (const auto& [name, value] : request.query) {
    const auto named = [&](const Parameter& parameter) {
      return parameter.name == name;
    };
    const Parameter* parameter = nullptr;
    if (const auto it = absl::c_find_if(known, named); it != known.end()) {
      parameter = &*it;
    } else if (const auto common = absl::c_find_if(kCommon, named);
               common != kCommon.end()) {
      parameter = &*common;
    }
    const auto error =
      parameter
        ? ValueError(*parameter, value)
        : absl::StrCat("request [",
                       request.target.substr(0, request.target.find('?')),
                       "] contains unrecognized parameter: [", name, "]");
    if (!error.empty()) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 error);
      return true;
    }
  }
  return false;
}

}  // namespace sdb::network::http::es
