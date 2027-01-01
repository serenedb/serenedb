////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/planning/file_pruner.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "server/remote/iceberg/expression/value.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"
#include "server/remote/iceberg/planning/predicate.hpp"
#include "server/remote/iceberg/statistics/predicate_stats.hpp"
#include "server/remote/iceberg/statistics/variant_statistics.hpp"

namespace duckdb {
namespace {

struct FilteredField {
  optional_ptr<const IcebergColumnDefinition> column;
  std::vector<int32_t> parent_ids;
  std::vector<std::string> variant_path;
};

std::optional<FilteredField> FindFilteredField(
  const IcebergColumnDefinition& root, const ColumnIndex& index) {
  FilteredField field{.column = root};
  if (!index.IsPushdownExtract()) {
    return field;
  }
  const auto* step = &index;
  while (step->HasChildren()) {
    if (step->ChildIndexCount() != 1) {
      return std::nullopt;
    }
    step = &step->GetChildIndex(0);
    const auto type = field.column->type.id();
    if (type == LogicalTypeId::VARIANT && !step->HasPrimaryIndex()) {
      field.variant_path.push_back(step->GetFieldName());
    } else if (type == LogicalTypeId::STRUCT && step->HasPrimaryIndex()) {
      field.parent_ids.push_back(field.column->id);
      field.column = field.column->GetChild(step->GetPrimaryIndex());
      if (!field.column) {
        return std::nullopt;
      }
    } else {
      return std::nullopt;
    }
  }
  if (field.column->type != index.GetScanType()) {
    return std::nullopt;
  }
  return field;
}

//! An absent null count tells us nothing, so assume both kinds of row are
//! present.
void ApplyNullCounts(const IcebergDataFile& data_file,
                     const FilteredField& field, IcebergPredicateStats& stats) {
  stats.has_null = field.column->type.id() == LogicalTypeId::VARIANT;
  stats.has_not_null = true;
  const auto apply = [&](int32_t column_id) {
    const auto values = data_file.value_counts.find(column_id);
    const auto nulls = data_file.null_value_counts.find(column_id);
    const bool has_null_count = nulls != data_file.null_value_counts.end();
    const auto null_count = has_null_count ? nulls->second : 0;
    stats.has_null |= !has_null_count || null_count > 0;
    stats.has_not_null &=
      values == data_file.value_counts.end() || values->second > null_count;
  };
  apply(field.column->id);
  absl::c_for_each(field.parent_ids, apply);

  if (stats.geometry_stats) {
    stats.geometry_stats->Set(stats.has_null
                                ? StatsInfo::CAN_HAVE_NULL_VALUES
                                : StatsInfo::CANNOT_HAVE_NULL_VALUES);
    stats.geometry_stats->Set(stats.has_not_null
                                ? StatsInfo::CAN_HAVE_VALID_VALUES
                                : StatsInfo::CANNOT_HAVE_VALID_VALUES);
  }
}

}  // namespace

std::span<const IcebergFilePruner::PartitionFilter>
IcebergFilePruner::PartitionFilters(const IcebergPartitionSpec& spec) {
  if (filtered_spec == &spec) {
    return partition_filters;
  }
  partition_filters.clear();
  const auto& source_to_column_id = schema.GetSourceIdMap();
  for (idx_t i = 0; i < spec.fields.size(); i++) {
    const auto source_it = source_to_column_id.find(spec.fields[i].source_id);
    if (source_it == source_to_column_id.end()) {
      // Historical partition sources can be absent from the selected schema.
      continue;
    }
    if (auto filter =
          table_filters.GetFilterForColumnIndex(source_it->second)) {
      partition_filters.push_back({i, source_it->second, std::move(filter)});
    }
  }
  filtered_spec = &spec;
  return partition_filters;
}

bool IcebergFilePruner::FilePartitionMatchesFilter(
  const IcebergDataFile& data_file, const IcebergManifestFile& manifest_file) {
  if (data_file.partition_info.empty()) {
    return true;
  }

  auto partition_spec_it =
    metadata.partition_specs.find(manifest_file.partition_spec_id);
  if (partition_spec_it == metadata.partition_specs.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Data file ", data_file.file_path, " has partition spec ",
              manifest_file.partition_spec_id,
              " while the metadata does not have this partition spec"));
  }
  auto& partition_spec = partition_spec_it->second;
  for (const auto& [field_idx, column_id, table_filter] :
       PartitionFilters(partition_spec)) {
    const auto& field = partition_spec.fields[field_idx];
    const auto* value =
      FindPartitionValue(data_file.partition_info, field.partition_field_id);
    if (!value) {
      continue;
    }
    IcebergPredicateStats stats;
    stats.lower_bound = *value;
    stats.upper_bound = *value;
    if (value->IsNull()) {
      stats.has_null = true;
    } else {
      stats.has_not_null = true;
    }

    if (field.transform.Type() == IcebergTransformType::IDENTITY &&
        value->type().IsFloating()) {
      stats.has_nan = !value->IsNull() && IcebergValue::IsNaN(*value);
    }

    if (!IcebergPredicate::MatchBounds(context, *table_filter, stats,
                                       field.transform)) {
      auto& source_column =
        IcebergTableSchema::GetFromColumnIndex(schema.columns, column_id, 0);
      auto partition_value_raw_str =
        stats.lower_bound ? stats.lower_bound->ToString() : "NULL";
      auto partition_value_transformed_str =
        stats.lower_bound
          ? field.transform.PartitionValueToString(*stats.lower_bound)
          : "NULL";
      DUCKDB_LOG(context, IcebergLogType,
                 "Iceberg Filter Pushdown, skipped 'data_file': '%s', "
                 "partition column '%s' has raw value %s "
                 "with transform '%s'. '%s(%s)=%s' does not match filter: %s",
                 data_file.file_path, source_column.name,
                 partition_value_raw_str, field.transform.RawType(),
                 field.transform.RawType(), partition_value_raw_str,
                 partition_value_transformed_str,
                 table_filter->ToString(source_column.name));
      return false;
    }
  }
  return true;
}

bool IcebergFilePruner::FileMatchesFilter(
  const IcebergManifestFile& manifest_file,
  const IcebergManifestEntry& manifest_entry) {
  D_ASSERT(table_filters.HasFilters());
  auto& data_file = manifest_entry.data_file;
  if (!FilePartitionMatchesFilter(data_file, manifest_file)) {
    return false;
  }

  for (auto& entry : table_filters) {
    const auto field = FindFilteredField(
      *schema.columns[entry.first.GetPrimaryIndex()], entry.first);
    if (!field) {
      continue;
    }
    auto& column = *field->column;

    if (data_file.content ==
        IcebergManifestEntryContentType::POSITION_DELETES) {
      continue;
    }

    auto& column_id = column.id;
    if (!metadata.mappings.empty() &&
        absl::c_none_of(metadata.mappings, [&](const auto& mapping) {
          return mapping.field_id == column_id;
        })) {
      continue;
    }

    auto lower_bound_it = data_file.lower_bounds.find(column_id);
    auto upper_bound_it = data_file.upper_bounds.find(column_id);
    Value lower_bound;
    Value upper_bound;
    if (lower_bound_it != data_file.lower_bounds.end()) {
      lower_bound = lower_bound_it->second;
    }
    if (upper_bound_it != data_file.upper_bounds.end()) {
      upper_bound = upper_bound_it->second;
    }
    IcebergPredicateStats stats;

    if (column.type.id() == LogicalTypeId::VARIANT) {
      if (lower_bound.IsNull() || upper_bound.IsNull()) {
        continue;
      }
      Value lower_decoded;
      Value upper_decoded;
      Value lower_variant;
      Value upper_variant;
      auto lower_blob = lower_bound.GetValueUnsafe<string_t>();
      auto upper_blob = upper_bound.GetValueUnsafe<string_t>();
      if (IcebergVariantBoundsReader::Deserialize(context, lower_blob,
                                                  lower_decoded) &&
          IcebergVariantBoundsReader::RekeyBoundsVariant(
            lower_decoded, field->variant_path, lower_variant)) {
        stats.SetLowerBound(lower_variant);
      }
      if (IcebergVariantBoundsReader::Deserialize(context, upper_blob,
                                                  upper_decoded) &&
          IcebergVariantBoundsReader::RekeyBoundsVariant(
            upper_decoded, field->variant_path, upper_variant)) {
        stats.SetUpperBound(upper_variant);
      }
    } else {
      stats = IcebergPredicateStats::DeserializeBounds(
        context, lower_bound, upper_bound, column.name, column.type);
      if (stats.geometry_stats &&
          ModelOf(column.type) == GeometryModel::SPHERE) {
        auto& box = GeometryStats::GetExtent(*stats.geometry_stats);
        box = irs::geo::CoverArcs(box);
      }
    }

    if (GeoType::IsGeo(column.type) && !stats.geometry_stats) {
      // A missing bbox is unknown, but the null counts can still prove that no
      // geometry matches.
      stats.geometry_stats = std::make_shared<BaseStatistics>(
        GeometryStats::CreateUnknown(column.type));
    }
    ApplyNullCounts(data_file, *field, stats);

    auto nan_counts_it = data_file.nan_value_counts.find(column_id);
    if (nan_counts_it != data_file.nan_value_counts.end()) {
      stats.has_nan = nan_counts_it->second > 0;
    }

    auto& filter = *entry.second;
    if (!IcebergPredicate::MatchBounds(context, filter, stats,
                                       IcebergTransform::Identity())) {
      DUCKDB_LOG(
        context, IcebergLogType,
        "Iceberg Filter Pushdown, skipped 'data_file': '%s', column '%s' with "
        "bounds [%s, %s] did not match filter: %s",
        data_file.file_path, column.name,
        stats.lower_bound ? stats.lower_bound->ToString() : "N/A",
        stats.upper_bound ? stats.upper_bound->ToString() : "N/A",
        filter.ToString(column.name));
      return false;
    }
  }
  return true;
}

bool IcebergFilePruner::DeleteManifestMatchesDataFile(
  const IcebergManifestFile& delete_manifest,
  const IcebergManifestFile& data_manifest,
  const IcebergManifestEntry& data_manifest_entry) const {
  if (!delete_manifest.sequence_number) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Delete manifest ", delete_manifest.manifest_path,
                            " does not have a sequence number"));
  }
  if (*delete_manifest.sequence_number <
      data_manifest_entry.GetSequenceNumber(data_manifest)) {
    return false;
  }

  auto partition_spec_it =
    metadata.partition_specs.find(delete_manifest.partition_spec_id);
  if (partition_spec_it == metadata.partition_specs.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Delete manifest ", delete_manifest.manifest_path,
              " references partition_spec_id ",
              delete_manifest.partition_spec_id, " which doesn't exist"));
  }
  auto& delete_partition_spec = partition_spec_it->second;
  if (delete_partition_spec.IsUnpartitioned()) {
    return true;
  }
  if (delete_manifest.partition_spec_id != data_manifest.partition_spec_id) {
    return false;
  }
  auto& field_summaries = delete_manifest.partitions;
  if (field_summaries.empty()) {
    //! NOTE: This is conservative: the manifest doesn't have partition stats,
    //! but the partition spec matches So the manifest entries in the delete
    //! manifest might still apply
    return true;
  }

  if (delete_partition_spec.fields.size() != field_summaries.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Delete manifest has ", field_summaries.size(),
                            " partition summaries but partition spec ",
                            delete_manifest.partition_spec_id, " has ",
                            delete_partition_spec.fields.size(), " fields"));
  }

  for (idx_t field_idx = 0; field_idx < delete_partition_spec.fields.size();
       field_idx++) {
    auto& field = delete_partition_spec.fields[field_idx];
    const auto* partition_value = FindPartitionValue(
      data_manifest_entry.data_file.partition_info, field.partition_field_id);
    if (!partition_value) {
      return true;
    }
    auto& field_summary = field_summaries[field_idx];
    if (partition_value->IsNull()) {
      if (!field_summary.contains_null) {
        return false;
      }
      continue;
    }

    auto source_column =
      metadata.FindColumnByFieldId(NumericCast<int32_t>(field.source_id));
    if (!source_column) {
      return true;
    }
    auto partition_type =
      field.transform.GetSerializedType(source_column->type);
    auto typed_partition_value = partition_value->DefaultCastAs(partition_type);
    if (field_summary.contains_nan.value_or(true) &&
        IcebergValue::IsNaN(typed_partition_value)) {
      continue;
    }
    auto stats = IcebergPredicateStats::DeserializeBounds(
      context, field_summary.lower_bound, field_summary.upper_bound,
      source_column->name, partition_type);
    if (stats.lower_bound && typed_partition_value < *stats.lower_bound) {
      return false;
    }
    if (stats.upper_bound && typed_partition_value > *stats.upper_bound) {
      return false;
    }
  }
  return true;
}

bool IcebergFilePruner::EqualityDeleteMatchesDataFile(
  const IcebergDataFile& delete_file, const IcebergDataFile& data_file) const {
  auto& equality_ids = delete_file.equality_ids;

  for (auto field_id : equality_ids) {
    auto delete_null_count = delete_file.null_value_counts.find(field_id);
    if (delete_null_count == delete_file.null_value_counts.end() ||
        delete_null_count->second != 0) {
      //! A NULL delete key can match NULL data values - require a known zero
      //! null count
      continue;
    }

    auto delete_lower = delete_file.lower_bounds.find(field_id);
    auto delete_upper = delete_file.upper_bounds.find(field_id);
    auto data_lower = data_file.lower_bounds.find(field_id);
    auto data_upper = data_file.upper_bounds.find(field_id);
    if (delete_lower == delete_file.lower_bounds.end() ||
        delete_upper == delete_file.upper_bounds.end() ||
        data_lower == data_file.lower_bounds.end() ||
        data_upper == data_file.upper_bounds.end()) {
      continue;
    }

    auto column_p = metadata.FindColumnByFieldId(field_id);
    if (!column_p) {
      //! Could not locate the column in the current or any historical schema
      continue;
    }
    auto& column = *column_p;
    if (column.type.id() == LogicalTypeId::FLOAT ||
        column.type.id() == LogicalTypeId::DOUBLE) {
      auto delete_nan_count = delete_file.nan_value_counts.find(field_id);
      if (delete_nan_count == delete_file.nan_value_counts.end() ||
          delete_nan_count->second != 0) {
        //! Manifest bounds exclude NaNs - require a known zero NaN count
        continue;
      }
    }

    try {
      auto delete_stats = IcebergPredicateStats::DeserializeBounds(
        context, delete_lower->second, delete_upper->second, column.name,
        column.type);
      auto data_stats = IcebergPredicateStats::DeserializeBounds(
        context, data_lower->second, data_upper->second, column.name,
        column.type);
      if (!delete_stats.lower_bound || !delete_stats.upper_bound ||
          !data_stats.lower_bound || !data_stats.upper_bound ||
          delete_stats.lower_bound->IsNull() ||
          delete_stats.upper_bound->IsNull() ||
          data_stats.lower_bound->IsNull() ||
          data_stats.upper_bound->IsNull()) {
        continue;
      }
      //! Test for either of these conditions:
      //! data:                   L --------- U
      //! delete:                               L --------- U
      //! delete:   L --------- U
      if (*delete_stats.upper_bound < *data_stats.lower_bound ||
          *delete_stats.lower_bound > *data_stats.upper_bound) {
        DUCKDB_LOG(context, IcebergLogType,
                   "Iceberg Equality Delete Pruning, skipped "
                   "'equality_delete_file': '%s' for 'data_file': "
                   "'%s', equality field '%s' (field id %d) has bounds [%s, "
                   "%s] outside data bounds [%s, %s]",
                   delete_file.file_path, data_file.file_path, column.name,
                   field_id, delete_stats.lower_bound->ToString(),
                   delete_stats.upper_bound->ToString(),
                   data_stats.lower_bound->ToString(),
                   data_stats.upper_bound->ToString());
        return false;
      }
    } catch (const irs::SqlError& e) {
      DUCKDB_LOG_DEBUG(
        context,
        "Bounds for data file / equality delete file failed to deserialize in "
        "EqualityDeleteMatchesDataFile, ignoring error: %s",
        irs::pg::FullMessage(e.Error()));
      continue;
    }
  }
  return true;
}

bool IcebergFilePruner::DeleteFileMatchesDataFile(
  const IcebergManifestFile& delete_manifest,
  const IcebergManifestEntry& delete_manifest_entry,
  const IcebergManifestFile& data_manifest,
  const IcebergManifestEntry& data_manifest_entry) const {
  auto& delete_file = delete_manifest_entry.data_file;
  auto& data_file = data_manifest_entry.data_file;
  if (delete_file.referenced_data_file &&
      *delete_file.referenced_data_file != data_file.file_path) {
    return false;
  }

  auto delete_sequence_number =
    delete_manifest_entry.GetSequenceNumber(delete_manifest);
  auto data_sequence_number =
    data_manifest_entry.GetSequenceNumber(data_manifest);

  switch (delete_file.content) {
    case IcebergManifestEntryContentType::EQUALITY_DELETES: {
      if (delete_sequence_number <= data_sequence_number) {
        return false;
      }
      break;
    }
    case IcebergManifestEntryContentType::POSITION_DELETES: {
      if (delete_sequence_number < data_sequence_number) {
        return false;
      }
      break;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Unexpected manifest entry content type: ",
                              static_cast<int>(delete_file.content)));
  }

  auto partition_spec_it =
    metadata.partition_specs.find(delete_manifest.partition_spec_id);
  if (partition_spec_it == metadata.partition_specs.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Delete manifest ", delete_manifest.manifest_path,
              " references partition_spec_id ",
              delete_manifest.partition_spec_id, " which doesn't exist"));
  }
  if (!partition_spec_it->second.IsUnpartitioned()) {
    if (delete_manifest.partition_spec_id != data_manifest.partition_spec_id) {
      return false;
    }

    //! Both files are under this spec, so its fields are the partition.
    for (auto& field : partition_spec_it->second.fields) {
      const auto* delete_value = FindPartitionValue(delete_file.partition_info,
                                                    field.partition_field_id);
      const auto* data_value =
        FindPartitionValue(data_file.partition_info, field.partition_field_id);
      if (!delete_value || !data_value) {
        return false;
      }
      if (!Value::NotDistinctFrom(*delete_value, *data_value)) {
        return false;
      }
    }
  }
  if (delete_file.content ==
      IcebergManifestEntryContentType::EQUALITY_DELETES) {
    return EqualityDeleteMatchesDataFile(delete_file, data_file);
  }
  return true;
}

bool IcebergFilePruner::ManifestMatchesFilter(
  const IcebergManifestFile& manifest) {
  auto spec_id = manifest.partition_spec_id;
  auto partition_spec_it = metadata.partition_specs.find(spec_id);
  if (partition_spec_it == metadata.partition_specs.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Manifest ", manifest.manifest_path,
                            " references 'partition_spec_id' ", spec_id,
                            " which doesn't exist"));
  }
  auto& partition_spec = partition_spec_it->second;
  auto& field_summaries = manifest.partitions;
  if (field_summaries.empty()) {
    return true;
  }

  if (partition_spec.fields.size() != field_summaries.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Manifest has ", field_summaries.size(),
              " 'field_summary' entries but the referenced partition spec has ",
              partition_spec.fields.size(), " fields"));
  }
  if (!table_filters.HasFilters()) {
    return true;
  }

  for (const auto& [field_idx, column_id, table_filter] :
       PartitionFilters(partition_spec)) {
    auto& field_summary = field_summaries[field_idx];
    auto& field = partition_spec.fields[field_idx];
    auto& column =
      IcebergTableSchema::GetFromColumnIndex(schema.columns, column_id, 0);
    auto result_type = field.transform.GetSerializedType(column.type);
    auto stats = IcebergPredicateStats::DeserializeBounds(
      context, field_summary.lower_bound, field_summary.upper_bound,
      column.name, result_type);
    stats.has_nan = field_summary.contains_nan;
    stats.has_null = field_summary.contains_null;
    stats.has_not_null = true;

    if (!IcebergPredicate::MatchBounds(context, *table_filter, stats,
                                       field.transform)) {
      DUCKDB_LOG(context, IcebergLogType,
                 "Iceberg Filter Pushdown, skipped 'manifest_file': '%s', "
                 "column '%s' with "
                 "transform '%s', bounds [%s, %s] did not match filter: %s",
                 manifest.manifest_path, column.name, field.transform.RawType(),
                 stats.lower_bound ? stats.lower_bound->ToString() : "N/A",
                 stats.upper_bound ? stats.upper_bound->ToString() : "N/A",
                 table_filter->ToString(column.name));
      return false;
    }
  }
  return true;
}

}  // namespace duckdb
