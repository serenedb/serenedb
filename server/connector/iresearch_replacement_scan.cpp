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

#include "connector/iresearch_replacement_scan.h"

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/function/replacement_scan.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression_binder/where_binder.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>

#include "catalog/entry/inverted_index.h"
#include "connector/scan/scan_bind.h"

namespace sdb::connector {
namespace {

std::unique_ptr<duckdb::TableRef> IResearchReplacementScan(
  duckdb::ClientContext& context, duckdb::ReplacementScanInput& input) {
  const auto found = input.retriever.GetEntry(
    duckdb::AclMode::NoRights,
    duckdb::EntryLookupInfo{
      duckdb::CatalogType::INDEX_ENTRY,
      duckdb::Binder::BindTableName(input.retriever, input.name),
      duckdb::QueryErrorContext{input.location}},
    duckdb::OnEntryNotFound::RETURN_NULL);
  if (!found || found->type != duckdb::CatalogType::INDEX_ENTRY ||
      !catalog::IsInvertedIndex(found->Cast<duckdb::IndexCatalogEntry>())) {
    return nullptr;
  }
  auto& index = found->Cast<duckdb::IndexCatalogEntry>();
  const auto path =
    index.ParentSchemaPath(index.catalog.GetCatalogTransaction(context));
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> arguments;
  arguments.reserve(path.size() + 2);
  arguments.emplace_back(duckdb::ConstantExpression::String(
    index.ParentCatalog().GetName().GetIdentifierName()));
  for (const auto& schema : path) {
    arguments.emplace_back(
      duckdb::ConstantExpression::String(schema.GetIdentifierName()));
  }
  arguments.emplace_back(
    duckdb::ConstantExpression::String(index.name.GetIdentifierName()));

  auto ref = std::make_unique<duckdb::TableFunctionRef>();
  ref->function = std::make_unique<duckdb::FunctionExpression>(
    "iresearch_scan", std::move(arguments));
  return std::move(ref);
}

void FilterPartialIndexScan(duckdb::ClientContext& context,
                            std::unique_ptr<duckdb::LogicalOperator>& op) {
  auto& get = op->Cast<duckdb::LogicalGet>();
  if (get.function.GetName() != "iresearch_scan") {
    return;
  }
  const auto& bind = get.bind_data->Cast<ScanBindData>();
  if (bind.relation.kind != ScanEntryKind::SearchTableIndex ||
      !bind.relation.inverted_index->where_clause) {
    return;
  }
  const auto& index = *bind.relation.inverted_index;
  auto binder = duckdb::Binder::CreateBinder(context);
  binder->bind_context.AddTableFunction(get.table_index, index.name, get.names,
                                        get.returned_types,
                                        get.GetMutableColumnIds(), nullptr, {});
  duckdb::WhereBinder where_binder(*binder, context);
  auto predicate = index.where_clause->Copy();
  auto filter =
    std::make_unique<duckdb::LogicalFilter>(where_binder.Bind(predicate));
  filter->AddChild(std::move(op));
  op = std::move(filter);
}

}  // namespace

void FilterPartialIndexScans(duckdb::ClientContext& context,
                             duckdb::LogicalOperator& plan) {
  for (auto& child : plan.children) {
    FilterPartialIndexScans(context, *child);
    if (child->type == duckdb::LogicalOperatorType::LOGICAL_GET) {
      FilterPartialIndexScan(context, child);
    }
  }
}

}  // namespace sdb::connector

std::unique_ptr<duckdb::TableRef> duckdb::ScanSearchIndex(
  duckdb::ClientContext& context, duckdb::ReplacementScanInput& input) {
  return sdb::connector::IResearchReplacementScan(context, input);
}
