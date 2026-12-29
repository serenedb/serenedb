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

#include "connector/equality_deletes.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/conjunction_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/subquery_expression.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/tableref/column_data_ref.hpp>
#include <iresearch/planner/stored_definition.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/tracked.hpp>
#include <iresearch/utils/tracked.hpp>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/iceberg/core/deletes/iceberg_equality_delete.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_list.hpp"

namespace sdb::connector {
namespace {

using catalog::ViewColumn;
using duckdb::ExpressionType;
using duckdb::IcebergEqualityDeleteFile;
using duckdb::ParsedExpression;

struct DeletedValue {
  size_t column = 0;
  duckdb::Value value;
};
using DeletedRow = irs::TrackedVector<DeletedValue>;
using DeleteFiles =
  irs::TrackedVector<std::reference_wrapper<const IcebergEqualityDeleteFile>>;

struct Covered {
  irs::TrackedVector<uint64_t> files;
  DeleteFiles deletes;
};

irs::TrackedVector<Covered> GroupByDeletes(const IcebergObserve& observe) {
  irs::TrackedVector<Covered> groups;
  irs::TrackedFlatHashMap<std::vector<const IcebergEqualityDeleteFile*>, size_t>
    known;
  for (const auto& covered : observe.eq_covered) {
    auto task =
      observe.List().GetScanPlanner().GetScanTask(covered.listing_idx);
    if (!task) {
      continue;
    }
    std::erase_if(task->delete_files, [&](const auto& file) {
      return file.content !=
               duckdb::IcebergManifestEntryContentType::EQUALITY_DELETES ||
             !observe.IsNew(file.sequence_number);
    });
    auto deletes = observe.List().ProcessDeletes(*task).equality_deletes;
    if (absl::c_all_of(deletes, [](const IcebergEqualityDeleteFile& file) {
          return file.equality_values.size() == 0;
        })) {
      continue;
    }
    std::vector<const IcebergEqualityDeleteFile*> key;
    key.reserve(deletes.size());
    for (const IcebergEqualityDeleteFile& file : deletes) {
      key.push_back(&file);
    }
    const auto [group, added] =
      known.try_emplace(std::move(key), groups.size());
    if (added) {
      groups.push_back({.deletes = std::move(deletes)});
    }
    groups[group->second].files.push_back(covered.file_id);
  }
  return groups;
}

std::optional<size_t> ColumnShowingStored(int32_t field,
                                          const IcebergObserve& observe,
                                          std::span<const duckdb::idx_t> shown,
                                          std::span<const ViewColumn> columns) {
  const auto& stored = observe.GlobalColumns();
  const auto column =
    absl::c_find_if(stored, [&](const duckdb::MultiFileColumnDefinition& each) {
      return !each.identifier.IsNull() &&
             each.identifier.GetValue<int32_t>() == field;
    });
  if (column == stored.end()) {
    return std::nullopt;
  }
  const auto position = static_cast<size_t>(column - stored.begin());
  const auto type = duckdb::WithoutRemoteName(column->type);
  for (size_t i = 0; i != columns.size(); ++i) {
    const bool is_cast = columns[i].type != type;
    if (shown[i] == position && !is_cast) {
      return i;
    }
  }
  return std::nullopt;
}

std::string TextOf(const DeletedRow& row) {
  std::string text;
  for (const auto& [column, value] : row) {
    absl::StrAppend(&text, column, value.IsNull() ? "!" : "=", value.ToString(),
                    ";");
  }
  return text;
}

std::optional<irs::TrackedVector<DeletedRow>> RowsOf(
  const DeleteFiles& deletes, const IcebergObserve& observe,
  std::span<const duckdb::idx_t> shown, std::span<const ViewColumn> of_view) {
  irs::TrackedVector<DeletedRow> rows;
  irs::TrackedFlatHashSet<std::string> seen;
  for (const IcebergEqualityDeleteFile& file : deletes) {
    std::vector<size_t> columns;
    columns.reserve(file.equality_ids.size());
    for (const auto field : file.equality_ids) {
      const auto column = ColumnShowingStored(field, observe, shown, of_view);
      if (!column) {
        return std::nullopt;
      }
      columns.push_back(*column);
    }
    const auto& values = file.equality_values;
    for (duckdb::idx_t i = 0; i != values.size(); ++i) {
      DeletedRow row;
      row.reserve(columns.size());
      for (size_t c = 0; c != columns.size(); ++c) {
        row.push_back({columns[c], values.GetValue(c, i)});
      }
      absl::c_sort(row,
                   [](const DeletedValue& left, const DeletedValue& right) {
                     return left.column < right.column;
                   });
      const bool has_null = absl::c_any_of(
        row, [](const DeletedValue& each) { return each.value.IsNull(); });
      if (!has_null || seen.insert(TextOf(row)).second) {
        rows.push_back(std::move(row));
      }
    }
  }
  return rows;
}

std::unique_ptr<ParsedExpression> Combined(
  ExpressionType type, std::vector<std::unique_ptr<ParsedExpression>> parts) {
  return parts.size() == 1 ? std::move(parts.front())
                           : std::make_unique<duckdb::ConjunctionExpression>(
                               type, std::move(parts));
}

std::unique_ptr<ParsedExpression> NameOf(const ViewColumn& column) {
  return std::make_unique<duckdb::ColumnRefExpression>(
    duckdb::Identifier{column.name});
}

std::unique_ptr<ParsedExpression> SameValues(
  const DeletedRow& row, std::span<const ViewColumn> columns) {
  std::vector<std::unique_ptr<ParsedExpression>> tests;
  tests.reserve(row.size());
  for (const auto& [column, value] : row) {
    auto name = NameOf(columns[column]);
    if (value.IsNull()) {
      tests.push_back(std::make_unique<duckdb::OperatorExpression>(
        ExpressionType::OPERATOR_IS_NULL, std::move(name)));
    } else {
      tests.push_back(std::make_unique<duckdb::ComparisonExpression>(
        ExpressionType::COMPARE_EQUAL, std::move(name),
        duckdb::ConstantExpression::FromValue(value)));
    }
  }
  return Combined(ExpressionType::CONJUNCTION_AND, std::move(tests));
}

std::unique_ptr<duckdb::ColumnDataCollection> TableOf(
  std::span<const DeletedRow* const> rows,
  const std::vector<duckdb::LogicalType>& types) {
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  auto table = std::make_unique<duckdb::ColumnDataCollection>(allocator, types);
  duckdb::DataChunk chunk;
  chunk.Initialize(allocator, types);
  for (const auto* row : rows) {
    const auto at = chunk.size();
    for (size_t i = 0; i != types.size(); ++i) {
      const auto& value = (*row)[i].value;
      chunk.data[i].SetValue(
        at, value.type() == types[i] ? value : value.DefaultCastAs(types[i]));
    }
    chunk.SetCardinalityUnsafe(at + 1);
    if (chunk.size() == STANDARD_VECTOR_SIZE) {
      table->Append(chunk);
      chunk.Reset();
    }
  }
  if (chunk.size() != 0) {
    table->Append(chunk);
  }
  return table;
}

std::unique_ptr<ParsedExpression> InTable(
  std::span<const DeletedRow* const> rows,
  std::span<const ViewColumn> columns) {
  const auto& first = *rows.front();
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::Identifier> names;
  std::vector<std::unique_ptr<ParsedExpression>> keys;
  types.reserve(first.size());
  names.reserve(first.size());
  keys.reserve(first.size());
  for (const auto& [column, _] : first) {
    types.push_back(columns[column].type);
    names.emplace_back(columns[column].name);
    keys.push_back(NameOf(columns[column]));
  }
  auto table = std::make_unique<duckdb::ColumnDataRef>(TableOf(rows, types),
                                                       std::move(names));
  table->alias = duckdb::Identifier{"deleted"};
  auto node = std::make_unique<duckdb::SelectNode>();
  node->select_list.push_back(std::make_unique<duckdb::StarExpression>());
  node->from_table = std::move(table);
  auto query = std::make_unique<duckdb::SelectStatement>();
  query->node = std::move(node);

  auto in = std::make_unique<duckdb::SubqueryExpression>();
  in->GetSubqueryTypeMutable() = duckdb::SubqueryType::ANY;
  in->GetComparisonTypeMutable() = ExpressionType::COMPARE_EQUAL;
  in->SubqueryMutable() = std::move(query);
  in->GetChildMutable() = keys.size() == 1
                            ? std::move(keys.front())
                            : duckdb::FunctionExpression::Builtin(
                                duckdb::Identifier{"row"}, std::move(keys));
  return in;
}

std::unique_ptr<ParsedExpression> AnyOf(std::span<const DeletedRow> rows,
                                        std::span<const ViewColumn> columns) {
  std::vector<std::unique_ptr<ParsedExpression>> branches;
  irs::TrackedVector<const DeletedRow*> complete;
  complete.reserve(rows.size());
  for (const auto& row : rows) {
    if (absl::c_any_of(
          row, [](const DeletedValue& each) { return each.value.IsNull(); })) {
      branches.push_back(SameValues(row, columns));
    } else {
      complete.push_back(&row);
    }
  }
  const auto before = [](const DeletedValue& left, const DeletedValue& right) {
    return left.column < right.column;
  };
  const auto same = [](const DeletedValue& left, const DeletedValue& right) {
    return left.column == right.column;
  };
  absl::c_stable_sort(
    complete, [&](const DeletedRow* left, const DeletedRow* right) {
      return absl::c_lexicographical_compare(*left, *right, before);
    });
  for (auto rest = std::span{complete}; !rest.empty();) {
    const auto end = absl::c_find_if(rest, [&](const DeletedRow* row) {
      return !absl::c_equal(*rest.front(), *row, same);
    });
    const auto count = static_cast<size_t>(end - rest.begin());
    branches.push_back(InTable(rest.first(count), columns));
    rest = rest.subspan(count);
  }
  return Combined(ExpressionType::CONJUNCTION_OR, std::move(branches));
}

std::unique_ptr<ParsedExpression> InFiles(std::span<const uint64_t> files) {
  std::vector<std::unique_ptr<ParsedExpression>> parts;
  parts.reserve(files.size() + 1);
  parts.push_back(std::make_unique<duckdb::ColumnRefExpression>(
    duckdb::Identifier{kFileIndexColumn}));
  for (const auto file : files) {
    parts.push_back(
      duckdb::ConstantExpression::FromValue(duckdb::Value::UBIGINT(file)));
  }
  return std::make_unique<duckdb::OperatorExpression>(
    ExpressionType::COMPARE_IN, std::move(parts));
}

}  // namespace

std::optional<std::unique_ptr<ParsedExpression>> RowsDeletedByValue(
  const IcebergObserve& observe, const ViewFastPath& source,
  std::span<const ViewColumn> columns) {
  if (absl::c_any_of(columns, [](const ViewColumn& column) {
        return column.name == kFileIndexColumn;
      })) {
    return std::nullopt;
  }
  using Names = std::vector<std::string_view>;
  const auto shown = SourceColumnsOf(
    source, observe.GlobalColumns() |
              std::views::transform(&duckdb::MultiFileColumnDefinition::name) |
              std::ranges::to<Names>());
  std::vector<std::unique_ptr<ParsedExpression>> branches;
  for (const auto& [files, deletes] : GroupByDeletes(observe)) {
    const auto rows = RowsOf(deletes, observe, shown, columns);
    if (!rows) {
      return std::nullopt;
    }
    std::vector<std::unique_ptr<ParsedExpression>> both;
    both.push_back(AnyOf(*rows, columns));
    both.push_back(InFiles(files));
    branches.push_back(
      Combined(ExpressionType::CONJUNCTION_AND, std::move(both)));
  }
  if (branches.empty()) {
    return nullptr;
  }
  return Combined(ExpressionType::CONJUNCTION_OR, std::move(branches));
}

}  // namespace sdb::connector
