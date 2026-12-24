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

#include "connector/functions/es_settings.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <array>
#include <cstdint>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <map>
#include <string>
#include <utility>

#include "connector/functions/es_analyzer.h"
#include "connector/functions/es_similarity.h"
#include "utils/json_builder.h"

namespace sdb::connector {
namespace {

using JsonType = simdjson::ondemand::json_type;
using Settings = EsSettings;

// The index settings of Elasticsearch, without "index.".
constexpr auto kKnown = std::to_array<std::string_view>({
  "allocation.existing_shards_allocator",
  "allocation.max_retries",
  "analyze.max_char_count",
  "analyze.max_token_count",
  "auto_expand_replicas",
  "blocks.metadata",
  "blocks.read",
  "blocks.read_only",
  "blocks.read_only_allow_delete",
  "blocks.write",
  "bloom_filter_for_id_field.enabled",
  "codec",
  "compound_format",
  "data_path",
  "default_pipeline",
  "dense_vector.experimental_features",
  "dense_vector.hnsw_enable_early_termination",
  "dense_vector.hnsw_filter_heuristic",
  "dense_vector.post_filter_selectivity_threshold",
  "dimensions",
  "dimensions_tsid_strategy_enabled",
  "disable_sequence_numbers",
  "dlm.frozen.created",
  "downsample.interval",
  "downsample.origin.name",
  "downsample.origin.uuid",
  "downsample.sampling_method",
  "downsample.source.name",
  "downsample.source.uuid",
  "downsample.status",
  "esql.stored_fields_sequential_proportion",
  "failure_store.version",
  "fast_refresh",
  "fielddata.cache",
  "final_pipeline",
  "flush_after_merge",
  "force_memory_term_dictionary",
  "format",
  "gc_deletes",
  "hidden",
  "highlight.max_analyzed_offset",
  "highlight.max_number_of_fragments",
  "highlight.weight_matches_mode.enabled",
  "indexing.slowlog.include.user",
  "indexing.slowlog.level",
  "indexing.slowlog.reformat",
  "indexing.slowlog.source",
  "indexing.slowlog.threshold.index.debug",
  "indexing.slowlog.threshold.index.info",
  "indexing.slowlog.threshold.index.trace",
  "indexing.slowlog.threshold.index.warn",
  "knn_eval.enabled",
  "lifecycle.indexing_complete",
  "lifecycle.name",
  "lifecycle.origination_date",
  "lifecycle.parse_origination_date",
  "lifecycle.prefer_ilm",
  "lifecycle.rollover_alias",
  "lifecycle.skip",
  "lifecycle.step.wait_time_threshold",
  "load_fixed_bitset_filters_eagerly",
  "logsdb.add_host_name_field",
  "logsdb.default_sort_on_message_template",
  "logsdb.route_on_sort_fields",
  "logsdb.sort_on_host_name",
  "logsdb.sort_on_message_template",
  "look_ahead_time",
  "look_back_time",
  "mapping.array_objects.limit",
  "mapping.coerce",
  "mapping.combine_dynamic_updates",
  "mapping.depth.limit",
  "mapping.dimension_fields.limit",
  "mapping.doc_values.multi_value",
  "mapping.doc_values.nullability",
  "mapping.doc_values.on_failure",
  "mapping.dynamic_strings.auto_keyword_subfield",
  "mapping.dynamic_strings.auto_text",
  "mapping.empty_keyword_string_as_null",
  "mapping.exclude_source_vectors",
  "mapping.field_name_length.ignore_dynamic_beyond_limit",
  "mapping.field_name_length.limit",
  "mapping.flattened.store_root_doc_values",
  "mapping.flattened_unmapped_fields.enabled",
  "mapping.ignore_above",
  "mapping.ignore_malformed",
  "mapping.index_disabled_by_default",
  "mapping.nested_fields.limit",
  "mapping.nested_objects.limit",
  "mapping.nested_parents.limit",
  "mapping.non_indexed_field.max_value_length",
  "mapping.pattern_text.disable_templating",
  "mapping.semantic_text.use_legacy_format",
  "mapping.source.mode",
  "mapping.synthetic_id",
  "mapping.synthetic_source.skip_ignored_source_read",
  "mapping.synthetic_source.skip_ignored_source_write",
  "mapping.synthetic_source_keep",
  "mapping.total_fields.ignore_dynamic_beyond_limit",
  "mapping.total_fields.limit",
  "mapping.use_columnar_id_mode_by_default",
  "mapping.use_doc_values_skipper",
  "max_adjacency_matrix_filters",
  "max_docvalue_fields_search",
  "max_inner_result_window",
  "max_ngram_diff",
  "max_refresh_listeners",
  "max_regex_length",
  "max_rescore_window",
  "max_result_window",
  "max_script_fields",
  "max_shingle_diff",
  "max_slices_per_scroll",
  "max_terms_count",
  "merge.intra_merge_parallelism_enabled",
  "merge.policy.deletes_pct_allowed",
  "merge.policy.expunge_deletes_allowed",
  "merge.policy.floor_segment",
  "merge.policy.max_merge_at_once",
  "merge.policy.max_merge_at_once_explicit",
  "merge.policy.max_merged_segment",
  "merge.policy.merge_factor",
  "merge.policy.segments_per_tier",
  "merge.policy.type",
  "merge.scheduler.auto_throttle",
  "merge.scheduler.max_merge_count",
  "merge.scheduler.max_thread_count",
  "mode",
  "number_of_replicas",
  "number_of_routing_shards",
  "number_of_shards",
  "optimize_auto_generated_id",
  "override_write_load_forecast",
  "percolator.map_unmapped_fields_as_text",
  "priority",
  "queries.cache.enabled",
  "query.default_field",
  "query.parse.allow_unmapped_fields",
  "query_string.lenient",
  "recovery.type",
  "recovery.use_synthetic_source",
  "refresh_interval",
  "requests.cache.enable",
  "rollup.source.name",
  "rollup.source.uuid",
  "routing.allocation.disk.watermark.ignore",
  "routing.allocation.enable",
  "routing.allocation.total_shards_per_node",
  "routing.rebalance.enable",
  "routing_partition_size",
  "routing_path",
  "search.idle.after",
  "search.slowlog.include.user",
  "search.slowlog.level",
  "search.slowlog.threshold.fetch.debug",
  "search.slowlog.threshold.fetch.info",
  "search.slowlog.threshold.fetch.trace",
  "search.slowlog.threshold.fetch.warn",
  "search.slowlog.threshold.query.debug",
  "search.slowlog.threshold.query.info",
  "search.slowlog.threshold.query.trace",
  "search.slowlog.threshold.query.warn",
  "semantic_text.default_inference_id",
  "seq_no.index_options",
  "shard.check_on_startup",
  "shard_limit.group",
  "slice.enabled",
  "soft_deletes.enabled",
  "soft_deletes.retention.operations",
  "soft_deletes.retention_lease.period",
  "sort.field",
  "sort.missing",
  "sort.mode",
  "sort.order",
  "source_only",
  "store.fs.directio_async_prefetch_limit",
  "store.fs.fs_lock",
  "store.preload",
  "store.snapshot.blob_cache.metadata_files.max_length",
  "store.snapshot.cache.enabled",
  "store.snapshot.cache.excluded_file_types",
  "store.snapshot.cache.prewarm.enabled",
  "store.snapshot.delete_searchable_snapshot",
  "store.snapshot.index_name",
  "store.snapshot.index_uuid",
  "store.snapshot.partial",
  "store.snapshot.repository_name",
  "store.snapshot.repository_uuid",
  "store.snapshot.snapshot_name",
  "store.snapshot.snapshot_uuid",
  "store.snapshot.uncached_chunk_size",
  "store.stats_refresh_interval",
  "store.type",
  "synthetic_id.bloom_filter.high_bits_per_doc",
  "synthetic_id.bloom_filter.large_segment_min_docs",
  "synthetic_id.bloom_filter.low_bits_per_doc",
  "synthetic_id.bloom_filter.max_size",
  "synthetic_id.bloom_filter.num_hash_functions",
  "synthetic_id.bloom_filter.optimized_merge",
  "synthetic_id.bloom_filter.small_segment_max_docs",
  "time_series.batch_indexing",
  "time_series.end_time",
  "time_series.es87tsdb_codec.enabled",
  "time_series.es95_codec.enabled",
  "time_series.start_time",
  "time_series.temporality_field",
  "top_metrics_max_size",
  "translog.durability",
  "translog.flush_threshold_age",
  "translog.flush_threshold_size",
  "translog.generation_threshold_size",
  "translog.retention.age",
  "translog.retention.size",
  "translog.sync_interval",
  "unassigned.node_left.delayed_timeout",
  "use_legacy_postings_format",
  "use_time_series_doc_values_format",
  "use_time_series_doc_values_format_large_binary_block_size",
  "use_time_series_doc_values_format_large_block_size",
  "verified_before_close",
  "verified_read_only",
  "warmer.enabled",
  "write.wait_for_active_shards",
  "xpack.ccr.following_index",
  "xpack.watcher.template.version",
});

constexpr auto kKnownGroups = std::to_array<std::string_view>({
  "analysis.",
  "routing.allocation.exclude.",
  "routing.allocation.include.",
  "routing.allocation.initial_recovery.",
  "routing.allocation.require.",
  "similarity.",
});

// Settings that change what is stored, found or allowed, and the only value
// that is supported.
struct Fixed {
  std::string_view name;
  std::string_view value;
};

constexpr auto kFixed = std::to_array<Fixed>({
  {"blocks.metadata", "false"},
  {"blocks.read", "false"},
  {"blocks.read_only", "false"},
  {"blocks.read_only_allow_delete", "false"},
  {"blocks.write", "false"},
  {"default_pipeline", "_none"},
  {"final_pipeline", "_none"},
  {"mapping.dynamic_strings.auto_keyword_subfield", "true"},
  {"mapping.dynamic_strings.auto_text", "true"},
  {"mapping.empty_keyword_string_as_null", "false"},
  {"mapping.field_name_length.ignore_dynamic_beyond_limit", "false"},
  {"mapping.ignore_above", "2147483647"},
  {"mapping.index_disabled_by_default", "false"},
  {"mapping.total_fields.ignore_dynamic_beyond_limit", "false"},
});

[[noreturn]] IRS_NO_INLINE void Refuse(std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(reason));
}

std::string Text(simdjson::ondemand::value value) {
  return std::string{
    value.type() == JsonType::string
      ? std::string_view{value.get_string()}
      : absl::StripAsciiWhitespace(std::string_view{value.raw_json()})};
}

std::string Json(const Settings& settings) {
  utils::JsonBuilder sb;
  sb.StartObject();
  for (const auto& [name, setting] : settings) {
    if (sb.View().size() > 1) {
      sb.Comma();
    }
    sb.AppendQuoted(name);
    sb.Colon();
    if (setting.list.empty()) {
      sb.AppendQuoted(setting.text);
      continue;
    }
    std::string_view separator = "[";
    for (const auto& value : setting.list) {
      sb.AppendRaw(std::exchange(separator, ","));
      sb.AppendQuoted(value);
    }
    sb.AppendRaw("]");
  }
  sb.EndObject();
  return std::string{sb.View()};
}

void Flatten(simdjson::ondemand::value value, std::string path, Settings& out) {
  switch (value.type()) {
    case JsonType::object:
      for (auto entry : value.get_object()) {
        Flatten(entry.value(),
                absl::StrCat(path, path.empty() ? "" : ".",
                             std::string_view{entry.unescaped_key()}),
                out);
      }
      return;
    case JsonType::array: {
      auto& list = out[std::move(path)].list;
      for (simdjson::ondemand::value element : value.get_array()) {
        list.push_back(Text(element));
      }
      return;
    }
    default:
      out[std::move(path)].text = Text(value);
  }
}

void CheckValue(std::string_view name, std::string_view value) {
  const auto refuse_parse = [&](std::string_view detail) {
    Refuse(absl::StrCat("Failed to parse value [", value,
                        "] for setting [index.", name, "]", detail));
  };
  if (name == "number_of_shards" || name == "number_of_replicas" ||
      name == "max_result_window") {
    const int32_t least = name == "number_of_replicas" ? 0 : 1;
    int32_t count = 0;
    if (!absl::SimpleAtoi(value, &count)) {
      refuse_parse("");
    }
    if (count < least) {
      refuse_parse(absl::StrCat(" must be >= ", least));
    }
    if (name == "number_of_shards" && count > 1024) {
      refuse_parse(" must be <= 1024");
    }
  } else if (name == "refresh_interval") {
    auto number = value;
    int64_t parsed = 0;
    if (value != "-1" && value != "0" &&
        (!absl::c_any_of(std::to_array<std::string_view>(
                           {"nanos", "micros", "ms", "s", "m", "h", "d"}),
                         [&](std::string_view unit) {
                           return absl::ConsumeSuffix(&number, unit);
                         }) ||
         !absl::SimpleAtoi(number, &parsed))) {
      Refuse(absl::StrCat(
        "failed to parse setting [index.refresh_interval] "
        "with value [",
        value, "] as a time value: unit is missing or unrecognized"));
    }
  } else if (name == "mode") {
    if (value == "time_series" || value == "logsdb" || value == "columnar" ||
        value == "logsdb_columnar") {
      Refuse(absl::StrCat("index mode [", value, "] is not supported yet"));
    }
    if (value != "standard" && value != "lookup") {
      Refuse(absl::StrCat("[", value,
                          "] is an invalid index mode, valid modes are: "
                          "[standard,time_series,logsdb,lookup,columnar,"
                          "logsdb_columnar]"));
    }
  } else if (name == "mapping.coerce" || name == "mapping.ignore_malformed") {
    if (value != "true" && value != "false") {
      Refuse(absl::StrCat("Failed to parse value [", value,
                          "] as only [true] or [false] are allowed."));
    }
  } else if (name == "codec") {
    if (!absl::c_linear_search(
          std::to_array<std::string_view>({"best_compression", "default",
                                           "legacy_best_compression",
                                           "legacy_default", "lucene_default"}),
          value)) {
      Refuse(
        absl::StrCat("unknown value for [index.codec] must be one of "
                     "[default, lucene_default, best_compression] but "
                     "was: ",
                     value));
    }
  } else if (name == "soft_deletes.enabled" && value != "true") {
    Refuse(
      "Creating indices with soft-deletes disabled is no longer supported. "
      "Please do not specify a value for setting "
      "[index.soft_deletes.enabled].");
  }
  const auto fixed = absl::c_find_if(
    kFixed, [&](const Fixed& entry) { return entry.name == name; });
  if (fixed != kFixed.end() && value != fixed->value) {
    Refuse(absl::StrCat("setting [index.", name, "] with value [", value,
                        "] is not supported yet"));
  }
}

}  // namespace

EsIndexSettings ReadEsSettings(simdjson::ondemand::value value) {
  Settings given;
  Flatten(value, {}, given);
  Settings settings;
  for (auto& [key, setting] : given) {
    const auto name = absl::StripPrefix(key, "index.");
    if (!name.empty() && setting.text != "null") {
      settings.emplace(name, std::move(setting));
    }
  }
  for (const auto& [name, setting] : settings) {
    if (!absl::c_binary_search(kKnown, name) &&
        !absl::c_any_of(kKnownGroups, [&](std::string_view group) {
          return absl::StartsWith(name, group);
        })) {
      Refuse(absl::StrCat("unknown setting [index.", name,
                          "] please check that any required plugins are "
                          "installed, or check the breaking changes "
                          "documentation for removed settings"));
    }
    CheckValue(name, setting.text);
  }
  const auto mode = settings.find("mode");
  const auto shards = settings.find("number_of_shards");
  if (mode != settings.end() && mode->second.text == "lookup" &&
      shards != settings.end() && shards->second.text != "1") {
    Refuse(
      absl::StrCat("index with [lookup] mode must have "
                   "[index.number_of_shards] set to 1 or unset; provided ",
                   shards->second.text));
  }
  const auto is = [&](std::string_view name, std::string_view text) {
    const auto setting = settings.find(name);
    return setting != settings.end() && setting->second.text == text;
  };
  return {.analyzers = ReadEsAnalyzers(settings),
          .normalizers = ReadEsNormalizers(settings),
          .similarities = ReadEsSimilarities(settings),
          .coerce = !is("mapping.coerce", "false"),
          .ignore_malformed = is("mapping.ignore_malformed", "true"),
          .json = Json(settings)};
}

}  // namespace sdb::connector
