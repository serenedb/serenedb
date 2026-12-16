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

#include "replication/repl_source.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/conjunction_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/subquery_expression.hpp>
#include <iresearch/parser/parsed_data/copy_info.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/update_query_node.hpp>
#include <iresearch/parser/statement/copy_statement.hpp>
#include <iresearch/parser/statement/delete_statement.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/statement/update_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/column_data_ref.hpp>
#include <iresearch/parser/tableref/joinref.hpp>
#include <iresearch/parser/tableref/subqueryref.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/pg/deserialize.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <stdexcept>
#include <utility>

#include "pg/connection_context.h"
#include "replication/repl_stream.h"

namespace sdb::replication {
namespace {

constexpr uint64_t kBatchRows = 1 << 17;

bool ReadTuple(std::string_view tuple, size_t columns,
               std::vector<PgColumn>& cells) {
  PgTupleReader reader{tuple};
  if (reader.Count() != columns) {
    return false;
  }
  cells.clear();
  cells.reserve(columns);
  while (reader.HasNext()) {
    cells.push_back(reader.Next());
  }
  return true;
}

struct ColDeser {
  irs::pg::DeserializationFunction<irs::pg::VectorSink> text = nullptr;
  irs::pg::DeserializationFunction<irs::pg::VectorSink> bin = nullptr;
};

void DecodeCell(irs::pg::DeserializeContext& dctx, duckdb::Vector& vec,
                duckdb::idx_t row, const PgColumn& col, const ColDeser& d,
                size_t column) {
  irs::pg::VectorSink sink{vec, row};
  switch (col.kind) {
    case TupleColKind::Null:
      sink.SetNull();
      return;
    case TupleColKind::Text:
      if (d.text != nullptr && d.text(dctx, col.data, sink)) {
        return;
      }
      break;
    case TupleColKind::Binary:
      if (d.bin != nullptr && d.bin(dctx, col.data, sink)) {
        return;
      }
      break;
    case TupleColKind::Unchanged:
      break;
  }
  if (col.kind == TupleColKind::Binary) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
      ERR_MSG("incorrect binary data format in logical replication column ",
              column + 1));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
    ERR_MSG("invalid input syntax in logical replication column ", column + 1));
}

std::unique_ptr<duckdb::TableRef> MakeReplSrc(
  const std::vector<std::string>& aliases) {
  auto ref = std::make_unique<duckdb::TableFunctionRef>();
  ref->function = std::make_unique<duckdb::FunctionExpression>(
    duckdb::Identifier{"repl_src"},
    std::vector<std::unique_ptr<duckdb::ParsedExpression>>{});
  ref->alias = "src";
  irs::containers::ReserveMore(ref->column_name_alias, aliases.size());
  for (const auto& a : aliases) {
    ref->column_name_alias.push_back(duckdb::Identifier{a});
  }
  return ref;
}

std::unique_ptr<duckdb::BaseTableRef> TargetTable(std::string_view schema,
                                                  std::string_view table) {
  auto ref = std::make_unique<duckdb::BaseTableRef>();
  ref->SetQualifiedName(duckdb::Identifier{}, duckdb::Identifier{schema},
                        duckdb::Identifier{table});
  ref->alias = "tgt";
  return ref;
}

std::unique_ptr<duckdb::SQLStatement> BuildInsert(
  std::string_view schema, std::string_view table,
  const std::vector<std::string>& cols) {
  auto node = std::make_unique<duckdb::InsertQueryNode>();
  node->SetQualifiedName(duckdb::Identifier{}, duckdb::Identifier{schema},
                         duckdb::Identifier{table});
  irs::containers::ReserveMore(node->columns, cols.size());
  for (const auto& c : cols) {
    node->columns.push_back(duckdb::Identifier{c});
  }
  node->column_order = duckdb::InsertColumnOrder::INSERT_BY_POSITION;

  auto select = std::make_unique<duckdb::SelectStatement>();
  auto sel = std::make_unique<duckdb::SelectNode>();
  sel->select_list.push_back(std::make_unique<duckdb::StarExpression>());
  sel->from_table = MakeReplSrc(cols);
  select->node = std::move(sel);
  node->select_statement = std::move(select);

  auto stmt = std::make_unique<duckdb::InsertStatement>();
  stmt->node = std::move(node);
  return stmt;
}

std::unique_ptr<duckdb::ParsedExpression> Column(std::string_view name,
                                                 std::string_view table) {
  return std::make_unique<duckdb::ColumnRefExpression>(
    duckdb::Identifier{name}, duckdb::Identifier{table});
}

std::unique_ptr<duckdb::ParsedExpression> Match(
  const std::vector<std::string>& keys, const std::vector<std::string>& sources,
  std::string_view target, bool full) {
  const auto cmp = full ? duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM
                        : duckdb::ExpressionType::COMPARE_EQUAL;
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> terms;
  terms.reserve(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    terms.push_back(std::make_unique<duckdb::ComparisonExpression>(
      cmp, Column(keys[i], target), Column(sources[i], "src")));
  }
  if (terms.size() == 1) {
    return std::move(terms.front());
  }
  return std::make_unique<duckdb::ConjunctionExpression>(
    duckdb::ExpressionType::CONJUNCTION_AND, std::move(terms));
}

std::unique_ptr<duckdb::TableRef> FirstMatches(
  std::string_view schema, std::string_view table,
  const std::vector<std::string>& keys,
  const std::vector<std::string>& aliases) {
  auto scan = TargetTable(schema, table);
  scan->alias = "t";
  auto join = std::make_unique<duckdb::JoinRef>();
  join->left = std::move(scan);
  join->right = MakeReplSrc(aliases);
  join->condition = Match(keys, aliases, "t", true);

  auto select = std::make_unique<duckdb::SelectNode>();
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> rowid;
  rowid.push_back(Column("rowid", "t"));
  auto first = std::make_unique<duckdb::FunctionExpression>(
    duckdb::Identifier{"min"}, std::move(rowid));
  first->SetAlias(duckdb::Identifier{"rid"});
  select->select_list.push_back(std::move(first));
  select->select_list.push_back(
    std::make_unique<duckdb::StarExpression>(duckdb::Identifier{"src"}));
  select->from_table = std::move(join);
  select->aggregate_handling = duckdb::AggregateHandling::FORCE_AGGREGATES;

  auto statement = std::make_unique<duckdb::SelectStatement>();
  statement->node = std::move(select);
  return std::make_unique<duckdb::SubqueryRef>(std::move(statement),
                                               duckdb::Identifier{"src"});
}

std::unique_ptr<duckdb::ParsedExpression> SameRow() {
  return std::make_unique<duckdb::ComparisonExpression>(
    duckdb::ExpressionType::COMPARE_EQUAL, Column("rowid", "tgt"),
    Column("rid", "src"));
}

std::unique_ptr<duckdb::SQLStatement> BuildDelete(
  std::string_view schema, std::string_view table,
  const std::vector<std::string>& keys, bool full) {
  auto node = std::make_unique<duckdb::DeleteQueryNode>();
  node->table = TargetTable(schema, table);
  if (full) {
    node->using_clauses.push_back(FirstMatches(schema, table, keys, keys));
    node->condition = SameRow();
  } else {
    node->using_clauses.push_back(MakeReplSrc(keys));
    node->condition = Match(keys, keys, "tgt", false);
  }

  auto stmt = std::make_unique<duckdb::DeleteStatement>();
  stmt->node = std::move(node);
  return stmt;
}

std::unique_ptr<duckdb::SQLStatement> BuildUpdate(
  std::string_view schema, std::string_view table,
  const std::vector<std::string>& keys, const std::vector<std::string>& sets,
  bool full) {
  std::vector<std::string> key_aliases;
  std::vector<std::string> aliases;
  key_aliases.reserve(keys.size());
  aliases.reserve(keys.size() + sets.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    key_aliases.push_back("k" + std::to_string(i));
    aliases.push_back(key_aliases.back());
  }
  for (size_t j = 0; j < sets.size(); ++j) {
    aliases.push_back("v" + std::to_string(j));
  }

  auto node = std::make_unique<duckdb::UpdateQueryNode>();
  node->table = TargetTable(schema, table);
  node->from_table =
    full ? FirstMatches(schema, table, keys, aliases) : MakeReplSrc(aliases);

  auto set_info = std::make_unique<duckdb::UpdateSetInfo>();
  irs::containers::ReserveMore(set_info->columns, sets.size());
  irs::containers::ReserveMore(set_info->expressions, sets.size());
  for (size_t j = 0; j < sets.size(); ++j) {
    set_info->columns.push_back(duckdb::Identifier{sets[j]});
    set_info->expressions.push_back(Column("v" + std::to_string(j), "src"));
  }
  set_info->condition =
    full ? SameRow() : Match(keys, key_aliases, "tgt", false);
  node->set_info = std::move(set_info);

  auto stmt = std::make_unique<duckdb::UpdateStatement>();
  stmt->node = std::move(node);
  return stmt;
}

void BuildKey(std::string& key, const std::vector<size_t>& keys,
              const std::vector<PgColumn>& cells) {
  key.clear();
  irs::containers::ReserveMore(key, keys.size());
  for (const auto i : keys) {
    const auto& cell = cells[i];
    key.push_back(static_cast<char>(cell.kind));
    const auto size = static_cast<uint32_t>(cell.data.size());
    key.append(reinterpret_cast<const char*>(&size), sizeof(size));
    key.append(cell.data);
  }
}

void Touch(ReplBatch& batch, std::string_view key) {
  message::Writer writer{batch.touched_keys};
  auto* data = writer.Alloc(key.size());
  std::memcpy(data, key.data(), key.size());
  writer.Commit(false);
  batch.touched.emplace(reinterpret_cast<const char*>(data), key.size());
}

bool DecodeRow(ReplBatch& batch, const PgOutputMessage& msg,
               const std::vector<ColDeser>& deser,
               irs::pg::DeserializeContext& dctx, duckdb::DataChunk& output,
               duckdb::idx_t row) {
  const auto relid = RowRelId(msg);
  if (!relid || *relid != batch.relid) {
    return false;
  }
  auto& shape = batch.row;
  if (!ShapeRow(msg, *batch.rel, shape) || !shape.SameAs(batch.shape)) {
    return false;
  }
  const auto& keys = shape.keys;
  const auto& cols = shape.cols;
  if (shape.op == 'I') {
    for (size_t j = 0; j < cols.size(); ++j) {
      DecodeCell(dctx, output.data[j], row, shape.cells[cols[j]], deser[j],
                 cols[j]);
    }
    return true;
  }
  if (shape.op == 'D') {
    BuildKey(batch.old_key, keys, shape.cells);
    if (batch.touched.contains(batch.old_key)) {
      return false;
    }
    Touch(batch, batch.old_key);
    for (size_t j = 0; j < keys.size(); ++j) {
      DecodeCell(dctx, output.data[j], row, shape.cells[keys[j]], deser[j],
                 keys[j]);
    }
    return true;
  }
  const auto& key_cells =
    shape.old_cells.empty() ? shape.cells : shape.old_cells;
  BuildKey(batch.old_key, keys, key_cells);
  BuildKey(batch.new_key, keys, shape.cells);
  const bool same_key = batch.old_key == batch.new_key;
  if (batch.touched.contains(batch.old_key) ||
      (!same_key && batch.touched.contains(batch.new_key))) {
    return false;
  }
  Touch(batch, batch.old_key);
  if (!same_key) {
    Touch(batch, batch.new_key);
  }
  const size_t nkeys = keys.size();
  for (size_t j = 0; j < nkeys; ++j) {
    DecodeCell(dctx, output.data[j], row, key_cells[keys[j]], deser[j],
               keys[j]);
  }
  for (size_t k = 0; k < cols.size(); ++k) {
    DecodeCell(dctx, output.data[nkeys + k], row, shape.cells[cols[k]],
               deser[nkeys + k], cols[k]);
  }
  return true;
}

struct ReplSourceBindData final : public duckdb::FunctionData {
  std::vector<duckdb::LogicalType> return_types;
  std::unique_ptr<duckdb::FunctionData> Copy() const override {
    auto r = std::make_unique<ReplSourceBindData>();
    r->return_types = return_types;
    return r;
  }
  bool Equals(const duckdb::FunctionData& other) const override {
    return return_types == other.Cast<ReplSourceBindData>().return_types;
  }
};

struct ReplSourceGlobalState final : public duckdb::GlobalTableFunctionState {
  ReplBatch* batch = nullptr;
  irs::pg::DeserializeContext dctx;
  std::vector<ColDeser> deser;
  bool finished = false;
};

std::unique_ptr<duckdb::FunctionData> BindReplSource(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  const ReplBatch* batch =
    ConnectionContext::Get(context).GetSideChannel<ReplBatch>();
  if (batch == nullptr || batch->rel == nullptr) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("repl_src: no active replication batch"));
  }
  const auto& shape = batch->shape;
  return_types.reserve(shape.keys.size() + shape.cols.size());
  names.reserve(shape.keys.size() + shape.cols.size());
  const auto emit = [&](size_t idx) {
    return_types.push_back(batch->rel->columns[idx].type);
    names.emplace_back(batch->rel->columns[idx].name);
  };
  for (size_t idx : shape.keys) {
    emit(idx);
  }
  for (size_t idx : shape.cols) {
    emit(idx);
  }
  auto result = std::make_unique<ReplSourceBindData>();
  result->return_types = return_types;
  return result;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitGlobalReplSource(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput&) {
  auto result = std::make_unique<ReplSourceGlobalState>();
  result->batch = ConnectionContext::Get(context).GetSideChannel<ReplBatch>();
  irs::pg::FillDeserializeContext(context, result->dctx);
  return result;
}

void ScanReplSource(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                    duckdb::DataChunk& output) {
  auto& g = input.global_state->Cast<ReplSourceGlobalState>();
  if (g.finished || g.batch == nullptr || g.batch->stream == nullptr) {
    output.SetCardinalityUnsafe(0);
    return;
  }
  const auto& bind = input.bind_data->Cast<ReplSourceBindData>();
  if (g.deser.empty() && !bind.return_types.empty()) {
    g.deser.reserve(bind.return_types.size());
    for (const auto& type : bind.return_types) {
      g.deser.push_back({irs::pg::GetDeserialization<irs::pg::VectorSink>(
                           type, irs::pg::VarFormat::Text),
                         irs::pg::GetDeserialization<irs::pg::VectorSink>(
                           type, irs::pg::VarFormat::Binary)});
    }
  }
  auto& stream = *g.batch->stream;
  duckdb::idx_t row = 0;
  while (row < STANDARD_VECTOR_SIZE) {
    const PgOutputMessage* m = stream.Current();
    if (m == nullptr) {
      if (row != 0) {
        break;
      }
      if (stream.Ended() || !input.interrupt_state ||
          input.results_execution_mode !=
            duckdb::AsyncResultsExecutionMode::TASK_EXECUTOR) {
        g.finished = true;
        break;
      }
      SDB_PARK_ONCE_ON_FAILURE("pause_subscription_apply_drained");
      if (stream.Park(*input.interrupt_state)) {
        input.async_result = duckdb::AsyncResultType::BLOCKED;
        break;
      }
      continue;
    }
    if (ReplStream::IsIdle(m) || g.batch->rows >= kBatchRows) {
      g.finished = true;
      break;
    }
    if (std::holds_alternative<BeginMessage>(*m) ||
        std::holds_alternative<CommitMessage>(*m)) {
      if (!g.batch->pass_through || !g.batch->pass_through(*m)) {
        break;
      }
      stream.Advance();
      continue;
    }
    if (!DecodeRow(*g.batch, *m, g.deser, g.dctx, output, row)) {
      break;
    }
    stream.Advance();
    ++g.batch->rows;
    ++row;
  }
  output.SetChildCardinality(row);
  if (g.batch->retained != nullptr && row != 0) {
    g.batch->retained->Append(output);
  }
}

}  // namespace

std::optional<uint32_t> RowRelId(const PgOutputMessage& msg) {
  if (const auto* m = std::get_if<InsertMessage>(&msg)) {
    return m->relation_id;
  }
  if (const auto* m = std::get_if<UpdateMessage>(&msg)) {
    return m->relation_id;
  }
  if (const auto* m = std::get_if<DeleteMessage>(&msg)) {
    return m->relation_id;
  }
  return std::nullopt;
}

namespace {

void PresentColumns(const std::vector<PgColumn>& cells,
                    std::vector<size_t>& out) {
  for (size_t i = 0; i < cells.size(); ++i) {
    if (cells[i].kind != TupleColKind::Unchanged) {
      out.push_back(i);
    }
  }
}

void KeyColumns(const RelInfo& rel, std::vector<size_t>& out) {
  for (size_t i = 0; i < rel.columns.size(); ++i) {
    if (rel.columns[i].is_key) {
      out.push_back(i);
    }
  }
}

}  // namespace

bool ShapeRow(const PgOutputMessage& msg, const RelInfo& rel, RowShape& shape) {
  const size_t columns = rel.columns.size();
  shape.keys.clear();
  shape.cols.clear();
  shape.old_cells.clear();
  shape.full = false;
  if (const auto* m = std::get_if<InsertMessage>(&msg)) {
    if (!ReadTuple(m->new_tuple, columns, shape.cells)) {
      return false;
    }
    shape.op = 'I';
    shape.cols.reserve(columns);
    for (size_t i = 0; i < columns; ++i) {
      shape.cols.push_back(i);
    }
    return true;
  }
  if (const auto* m = std::get_if<DeleteMessage>(&msg)) {
    if (!ReadTuple(m->old_tuple, columns, shape.cells)) {
      return false;
    }
    shape.op = 'D';
    if (m->old_is_key) {
      KeyColumns(rel, shape.keys);
    } else {
      shape.full = true;
      PresentColumns(shape.cells, shape.keys);
    }
    return !shape.keys.empty();
  }
  if (const auto* m = std::get_if<UpdateMessage>(&msg)) {
    if (!ReadTuple(m->new_tuple, columns, shape.cells) ||
        (m->has_old && !ReadTuple(m->old_tuple, columns, shape.old_cells))) {
      return false;
    }
    shape.op = 'U';
    PresentColumns(shape.cells, shape.cols);
    if (m->has_old && !m->old_is_key) {
      shape.full = true;
      PresentColumns(shape.old_cells, shape.keys);
    } else {
      KeyColumns(rel, shape.keys);
      if (!m->has_old && absl::c_any_of(shape.cols, [&](size_t i) {
            return !rel.columns[i].is_key;
          })) {
        std::erase_if(shape.cols,
                      [&](size_t i) { return rel.columns[i].is_key; });
      }
    }
    return !shape.keys.empty() && !shape.cols.empty();
  }
  return false;
}

std::unique_ptr<duckdb::SQLStatement> BuildReplStatement(
  char op, std::string_view schema, std::string_view table,
  const std::vector<std::string>& key_names,
  const std::vector<std::string>& col_names, bool full) {
  if (op == 'I') {
    return BuildInsert(schema, table, col_names);
  }
  if (op == 'D') {
    return BuildDelete(schema, table, key_names, full);
  }
  return BuildUpdate(schema, table, key_names, col_names, full);
}

std::unique_ptr<duckdb::SQLStatement> BuildUniqueConflictProbe(
  const ReplBatch& batch, duckdb::ColumnDataCollection& rows) {
  const auto& relation = *batch.rel;
  const auto& shape = batch.shape;
  const size_t nkeys = shape.keys.size();
  const auto source = [&](size_t column) -> std::optional<std::string> {
    const auto it = absl::c_find(shape.cols, column);
    if (it == shape.cols.end()) {
      return std::nullopt;
    }
    return absl::StrCat("c", nkeys + (it - shape.cols.begin()));
  };
  std::vector<duckdb::Identifier> names;
  names.reserve(nkeys + shape.cols.size());
  for (size_t i = 0; i < nkeys + shape.cols.size(); ++i) {
    names.emplace_back(absl::StrCat("c", i));
  }

  std::unique_ptr<duckdb::ParsedExpression> count;
  for (const auto& unique : relation.unique_keys) {
    std::vector<std::unique_ptr<duckdb::ParsedExpression>> terms;
    for (const auto column : unique) {
      auto from = source(column);
      if (!from) {
        terms.clear();
        break;
      }
      terms.push_back(std::make_unique<duckdb::ComparisonExpression>(
        duckdb::ExpressionType::COMPARE_EQUAL,
        Column(relation.columns[column].name, "tgt"), Column(*from, "src")));
    }
    if (terms.empty()) {
      continue;
    }
    if (shape.op == 'U') {
      std::vector<std::unique_ptr<duckdb::ParsedExpression>> self;
      self.reserve(nkeys);
      for (size_t i = 0; i < nkeys; ++i) {
        self.push_back(std::make_unique<duckdb::ComparisonExpression>(
          duckdb::ExpressionType::COMPARE_DISTINCT_FROM,
          Column(relation.columns[shape.keys[i]].name, "tgt"),
          Column(absl::StrCat("c", i), "src")));
      }
      terms.push_back(std::make_unique<duckdb::ConjunctionExpression>(
        duckdb::ExpressionType::CONJUNCTION_OR, std::move(self)));
    }
    auto probe = std::make_unique<duckdb::SelectNode>();
    probe->select_list.push_back(std::make_unique<duckdb::ConstantExpression>(
      duckdb::Literal::Integer(1)));
    probe->from_table = TargetTable(relation.schema, relation.table);
    probe->where_clause =
      terms.size() == 1
        ? std::move(terms.front())
        : std::make_unique<duckdb::ConjunctionExpression>(
            duckdb::ExpressionType::CONJUNCTION_AND, std::move(terms));
    auto exists = std::make_unique<duckdb::SubqueryExpression>();
    exists->GetSubqueryTypeMutable() = duckdb::SubqueryType::EXISTS;
    exists->SubqueryMutable() = std::make_unique<duckdb::SelectStatement>();
    exists->SubqueryMutable()->node = std::move(probe);
    auto hit = std::make_unique<duckdb::CastExpression>(
      duckdb::LogicalType::INTEGER, std::move(exists));
    if (!count) {
      count = std::move(hit);
      continue;
    }
    std::vector<std::unique_ptr<duckdb::ParsedExpression>> sum;
    sum.push_back(std::move(count));
    sum.push_back(std::move(hit));
    count = std::make_unique<duckdb::FunctionExpression>(
      duckdb::Identifier{"+"}, std::move(sum), nullptr, nullptr, false, true);
  }
  if (!count) {
    return nullptr;
  }

  auto ref = std::make_unique<duckdb::ColumnDataRef>(
    duckdb::optionally_owned_ptr<duckdb::ColumnDataCollection>(rows),
    std::move(names));
  ref->alias = "src";
  auto select = std::make_unique<duckdb::SelectNode>();
  select->select_list.push_back(std::make_unique<duckdb::FunctionExpression>(
    duckdb::Identifier{"count_star"},
    std::vector<std::unique_ptr<duckdb::ParsedExpression>>{}));
  select->from_table = std::move(ref);
  select->where_clause = std::make_unique<duckdb::ComparisonExpression>(
    duckdb::ExpressionType::COMPARE_GREATERTHAN, std::move(count),
    std::make_unique<duckdb::ConstantExpression>(duckdb::Literal::Integer(1)));
  auto stmt = std::make_unique<duckdb::SelectStatement>();
  stmt->node = std::move(select);
  return stmt;
}

std::unique_ptr<duckdb::SQLStatement> BuildTruncate(
  std::string_view schema, std::string_view table,
  std::span<const std::pair<std::string_view, std::string_view>> group) {
  auto node = std::make_unique<duckdb::DeleteQueryNode>();
  node->table = TargetTable(schema, table);
  node->is_truncate = true;
  irs::containers::ReserveMore(node->truncate_group, group.size());
  for (const auto& [group_schema, group_table] : group) {
    auto ref = TargetTable(group_schema, group_table);
    ref->alias = duckdb::Identifier{};
    node->truncate_group.push_back(std::move(ref));
  }
  auto stmt = std::make_unique<duckdb::DeleteStatement>();
  stmt->node = std::move(node);
  return stmt;
}

std::unique_ptr<duckdb::SQLStatement> BuildCopyFromStdin(
  std::string_view schema, std::string_view table,
  const std::vector<std::string>& columns, bool binary) {
  auto info = std::make_unique<duckdb::CopyInfo>();
  info->SetQualifiedName(duckdb::Identifier{}, duckdb::Identifier{schema},
                         duckdb::Identifier{table});
  info->select_list.reserve(columns.size());
  for (const auto& col : columns) {
    info->select_list.emplace_back(col);
  }
  info->is_from = true;
  info->file_path = "/dev/stdin";
  info->format = binary ? "binary" : "text";
  info->is_format_auto_detected = false;
  auto stmt = std::make_unique<duckdb::CopyStatement>();
  stmt->info = std::move(info);
  return stmt;
}

void RegisterReplicationSourceFunction(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader(db);
  duckdb::TableFunction func("repl_src", duckdb::FunctionSignature{},
                             ScanReplSource, BindReplSource,
                             InitGlobalReplSource);
  loader.AddFunction(func);
}

}  // namespace sdb::replication
