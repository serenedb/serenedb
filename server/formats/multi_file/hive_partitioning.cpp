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

#include "server/formats/multi_file/hive_partitioning.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/multi_file/pushdown.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

struct PartitioningColumnValue {
  explicit PartitioningColumnValue(std::string value_p)
    : value(std::move(value_p)) {}
  PartitioningColumnValue(std::string key_p, std::string value_p)
    : key(std::move(key_p)), value(std::move(value_p)) {}

  std::string key;
  std::string value;
};

static irs::containers::FlatHashMap<ProjectionIndex, PartitioningColumnValue>
GetKnownColumnValues(const std::string& filename,
                     const HivePartitioningFilterInfo& filter_info) {
  irs::containers::FlatHashMap<ProjectionIndex, PartitioningColumnValue> result;

  auto& column_map = filter_info.column_map;
  if (filter_info.filename_enabled) {
    auto lookup_column_id = column_map.find("filename");
    if (lookup_column_id != column_map.end()) {
      result.emplace(lookup_column_id->second,
                     PartitioningColumnValue(filename));
    }
  }

  if (filter_info.hive_enabled) {
    auto partitions = HivePartitioning::Parse(filename);
    for (auto& partition : partitions) {
      auto lookup_column_id = column_map.find(partition.first);
      if (lookup_column_id != column_map.end()) {
        result.emplace(
          lookup_column_id->second,
          PartitioningColumnValue(partition.first, partition.second));
      }
    }
  }

  return result;
}

// Takes an expression and converts a list of known column_refs to constants
static void ConvertKnownColRefToConstants(
  ClientContext& context, std::unique_ptr<Expression>& expr,
  const irs::containers::FlatHashMap<ProjectionIndex, PartitioningColumnValue>&
    known_column_values,
  TableIndex table_index) {
  if (expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    auto& bound_colref = downCast<BoundColumnRefExpression>(*expr);

    // This bound column ref is for another table
    if (table_index != bound_colref.Binding().table_index) {
      return;
    }

    auto lookup = known_column_values.find(bound_colref.Binding().column_index);
    if (lookup != known_column_values.end()) {
      auto& partition_val = lookup->second;
      Value result_val;
      if (partition_val.key.empty()) {
        // filename column - use directly
        result_val = Value(partition_val.value);
      } else {
        // hive partitioning column - cast the value to the target type
        result_val = HivePartitioning::GetValue(context, partition_val.key,
                                                partition_val.value,
                                                bound_colref.GetReturnType());
      }
      expr = std::make_unique<BoundConstantExpression>(std::move(result_val));
    }
  } else {
    ExpressionIterator::EnumerateChildren(
      *expr, [&](std::unique_ptr<Expression>& child) {
        ConvertKnownColRefToConstants(context, child, known_column_values,
                                      table_index);
      });
  }
}

std::string HivePartitioning::Escape(std::string_view input) {
  return StringUtil::URLEncode(input);
}

std::string HivePartitioning::EscapeValue(std::string_view input) {
  auto result = Escape(input);
  // the comparison is case-insensitive because on a case-insensitive file
  // system a value that differs only in case still lands in the directory that
  // is reserved for NULL values
  if (!IsNull(result) &&
      !absl::EqualsIgnoreCase(result, DEFAULT_PARTITION_NAME)) {
    return result;
  }
  // percent-encode the first character so the value gets its own directory
  // while still unescaping back to the original value
  const auto first = static_cast<unsigned char>(result[0]);
  char percent_encoded[3] = {'%'};
  absl::BytesToHexStringInternal<true>(&first, percent_encoded + 1, 1);
  return absl::StrCat(
    std::string_view(percent_encoded, sizeof(percent_encoded)),
    std::string_view(result).substr(1));
}

std::string HivePartitioning::Unescape(std::string_view input) {
  return StringUtil::URLDecode(input);
}

bool HivePartitioning::IsNull(std::string_view input) {
  return absl::EqualsIgnoreCase(input, "NULL") ||
         input == DEFAULT_PARTITION_NAME;
}

// matches hive partitions in file name. For example:
// - s3://bucket/var1=value1/bla/bla/var2=value2
//  - http(s)://domain(:port)/lala/kasdl/var1=value1/?not-a-var=not-a-value
//  - folder/folder/folder/../var1=value1/etc/.//var2=value2
absl::btree_map<std::string, std::string> HivePartitioning::Parse(
  std::string_view filename) {
  idx_t partition_start = 0;
  idx_t equality_sign = 0;
  bool candidate_partition = true;
  absl::btree_map<std::string, std::string> result;
  for (idx_t c = 0; c < filename.size(); c++) {
    if (filename[c] == '?' || filename[c] == '\n') {
      // get parameter or newline - not a partition
      candidate_partition = false;
    }
    if (filename[c] == '\\' || filename[c] == '/') {
      // separator
      if (candidate_partition && equality_sign > partition_start) {
        // we found a partition with an equality sign
        auto key = Unescape(
          filename.substr(partition_start, equality_sign - partition_start));
        std::string value(
          filename.substr(equality_sign + 1, c - equality_sign - 1));
        result.insert(std::make_pair(std::move(key), std::move(value)));
      }
      partition_start = c + 1;
      candidate_partition = true;
    } else if (filename[c] == '=') {
      if (equality_sign > partition_start) {
        // multiple equality signs - not a partition
        candidate_partition = false;
      }
      equality_sign = c;
    }
  }
  return result;
}

Value HivePartitioning::GetValue(ClientContext& context, std::string_view key,
                                 std::string_view str_val,
                                 const LogicalType& type) {
  // On SQLNULL, DuckDB writes "__HIVE_DEFAULT_PARTITION__", instead of string
  // version "NULL".
  if (str_val == DEFAULT_PARTITION_NAME) {
    return Value(type);
  }
  auto unescaped = Unescape(str_val);
  if (type == LogicalType::VARCHAR) {
    // for string values we can directly return the type
    return Value(std::move(unescaped));
  }
  const bool is_null = [&] {
    switch (type.id()) {
      case LogicalTypeId::VARCHAR:
        return unescaped.empty() && type.IsJSONType();
      case LogicalTypeId::BLOB:
        return IsNull(str_val);
      default:
        // Handle Hive NULL markers for non-string partition types
        return unescaped.empty() || IsNull(unescaped);
    }
  }();
  if (is_null) {
    return Value(type);
  }

  // cast to the target type
  Value value(std::move(unescaped));
  auto cast = TypeVisitor::Contains(type, LogicalTypeId::BLOB)
                ? value.DefaultTryCastAs(type)
                : value.TryCastAs(context, type);
  if (!cast) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Unable to cast '", value.ToString(),
              "' (from hive partition column '", absl::AsciiStrToUpper(key),
              "') to: '", type.ToString(), "'"));
  }
  return std::move(*cast);
}

// TODO: this can still be improved by removing the parts of filter expressions
// that are true for all remaining files.
//    currently, only expressions that cannot be evaluated during pushdown are
//    removed.
void HivePartitioning::ApplyFiltersToFileList(
  ClientContext& context, std::vector<OpenFileInfo>& files,
  std::vector<std::unique_ptr<Expression>>& filters,
  const HivePartitioningFilterInfo& filter_info, MultiFilePushdownInfo& info) {
  std::vector<OpenFileInfo> pruned_files;
  std::vector<bool> have_preserved_filter(filters.size(), false);
  std::vector<std::unique_ptr<Expression>> pruned_filters;
  irs::containers::FlatHashSet<idx_t> filters_applied_to_files;
  auto table_index = info.table_index;

  if ((!filter_info.filename_enabled && !filter_info.hive_enabled) ||
      filters.empty()) {
    return;
  }

  if (!info.extra_info.total_files.IsValid()) {
    info.extra_info.file_filter_expressions =
      std::vector<std::unique_ptr<Expression>>();
  }

  for (idx_t i = 0; i < files.size(); i++) {
    auto& file = files[i];
    bool should_prune_file = false;
    auto known_values = GetKnownColumnValues(file.path, filter_info);

    for (idx_t j = 0; j < filters.size(); j++) {
      auto& filter = filters[j];
      std::unique_ptr<Expression> filter_copy = filter->Copy();
      ConvertKnownColRefToConstants(context, filter_copy, known_values,
                                    table_index);
      // Evaluate the filter, if it can be evaluated here, we can not prune this
      // filter
      Value result_value;

      if (!filter_copy->IsScalar() || !filter_copy->IsFoldable() ||
          !ExpressionExecutor::TryEvaluateFoldable(context, *filter_copy,
                                                   result_value)) {
        // can not be evaluated only with the filename/hive columns added, we
        // can not prune this filter
        if (!have_preserved_filter[j]) {
          pruned_filters.emplace_back(filter->Copy());
          have_preserved_filter[j] = true;
        }
      } else if (result_value.IsNull() || !result_value.GetValue<bool>()) {
        // filter evaluates to false
        should_prune_file = true;
        // convert the filter to a table filter.
        if (filters_applied_to_files.find(j) ==
            filters_applied_to_files.end()) {
          info.extra_info.file_filters += filter->ToString();
          filters_applied_to_files.insert(j);
        }
      }
    }

    if (!should_prune_file) {
      pruned_files.push_back(file);
    }
  }

  D_ASSERT(filters.size() >= pruned_filters.size());

  for (idx_t i = 0;
       i < filters.size() && info.extra_info.file_filter_expressions; i++) {
    if (have_preserved_filter[i]) {
      continue;
    }
    auto retained = filters[i]->Copy();
    bool representable = true;
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      retained, [&](auto& column, std::unique_ptr<Expression>&) {
        auto binding = column.Binding();
        if (column.Depth() != 0 || binding.table_index != table_index ||
            binding.column_index.GetIndex() >= info.column_indexes.size()) {
          representable = false;
          return;
        }
        auto& index = info.column_indexes[binding.column_index.GetIndex()];
        if (index.IsVirtualColumn() || index.IsPushdownExtract() ||
            index.HasType()) {
          representable = false;
          return;
        }
        column.BindingMutable() =
          ColumnBinding(TableIndex(ExtraOperatorInfo::FILE_FILTER_TABLE_INDEX),
                        ProjectionIndex(index.GetPrimaryIndex()));
      });
    if (!representable) {
      info.extra_info.file_filter_expressions.reset();
      break;
    }
    info.extra_info.file_filter_expressions->push_back(std::move(retained));
  }

  info.extra_info.total_files = files.size();
  info.extra_info.filtered_files = pruned_files.size();

  filters = std::move(pruned_filters);
  files = std::move(pruned_files);
}

}  // namespace duckdb
