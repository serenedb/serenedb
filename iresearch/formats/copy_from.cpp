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

#include "iresearch/formats/copy_from.hpp"

#include "connector/relation_plan.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/function/table/read_csv.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {
namespace {

std::vector<std::unique_ptr<Expression>> BindDefaults(
  ClientContext& context, const CopyFromFunctionBindInput& input,
  const std::vector<Identifier>& names) {
  const auto columns = sdb::connector::ColumnsOf(context, input.relation);
  irs::containers::FlatHashMap<std::string_view, uint32_t> positions;
  positions.reserve(columns.size());
  for (uint32_t position = 0; position < columns.size(); position++) {
    positions.try_emplace(columns[position].name, position);
  }
  std::vector<std::unique_ptr<Expression>> defaults;
  defaults.reserve(names.size());
  for (auto& name : names) {
    defaults.push_back(input.binder.BindDefault(
      input.relation, positions.at(name.GetIdentifierName())));
  }
  return defaults;
}

void DuckDBDefaults(CopyInfo& info) {
  auto& options = info.options;
  options.try_emplace("allow_quoted_nulls",
                      std::vector<Value>{Value::BOOLEAN(false)});
  if (info.is_format_auto_detected || options.contains("auto_detect")) {
    return;
  }
  bool delimiter_given = false;
  for (auto& option : options) {
    delimiter_given |=
      option.first.StartsWith("delim") || option.first.StartsWith("sep");
  }
  if (!delimiter_given) {
    options.emplace("delimiter", std::vector<Value>{Value(",")});
  }
  auto quote =
    options.try_emplace("quote", std::vector<Value>{Value("\"")}).first->second;
  options.try_emplace("escape", std::move(quote));
  options.try_emplace("comment", std::vector<Value>{Value("")});
  options.try_emplace("skip", std::vector<Value>{Value::BIGINT(0)});
  options.try_emplace("header", std::vector<Value>{Value::BOOLEAN(false)});
}

}  // namespace

std::unique_ptr<FunctionData> PostgresCopyFromBind(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types, CopyFormat format,
  bool end_marker_stripped) {
  input.tf.get_partition_data = nullptr;
  input.tf.order_preservation_type = OrderPreservationType::NO_ORDER;
  const bool infer_csv =
    format == CopyFormat::CSV && input.info.is_format_auto_detected;
  auto options = infer_csv ? CopyFormatOptions{}
                           : ParseCopyFormatOptions(
                               format, FileSystem::GetFileSystem(context),
                               input.info.options);
  if (infer_csv || !options.foreign.empty()) {
    auto info = input.info.Copy();
    DuckDBDefaults(*info);
    CopyFromFunctionBindInput duckdb_input{*info, input.tf, input.relation,
                                           input.binder};
    return TableFunctionMultiFileWrapper::MultiFileBindCopy(
      context, duckdb_input, expected_names, expected_types);
  }
  CheckCopyFormatOptions(options, true);
  auto rules = std::make_shared<CopyFromRules>();
  rules->table = sdb::connector::NameOf(input.relation);
  rules->names.reserve(expected_names.size());
  for (auto& name : expected_names) {
    rules->names.push_back(name.GetIdentifierName());
  }
  rules->force_not_null =
    CopyColumnMask(options.force_not_null, expected_names, "FORCE_NOT_NULL",
                   CopyDialectKind::PG_COPY);
  rules->force_null = CopyColumnMask(options.force_null, expected_names,
                                     "FORCE_NULL", CopyDialectKind::PG_COPY);
  if (options.has_default) {
    rules->defaults = BindDefaults(context, input, expected_names);
  }
  rules->options = std::move(options);
  rules->end_marker_stripped = end_marker_stripped;
  return TableFunctionMultiFileWrapper::MultiFileBindCopyRules(
    context, input, expected_names, expected_types, std::move(rules));
}

}  // namespace duckdb
