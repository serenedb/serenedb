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

#include "server/parser/query_node/copy.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/entries_by_key.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/multi_file/filename_pattern.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/copy.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/bound_ref_wrapper.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder/table_function.hpp"
#include "server/planner/index_vector.hpp"
#include "server/planner/operator/copy_to_file.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/result_modifier.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {
namespace {

void CheckOptionNotNull(const Identifier& name, const Value& value) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("NULL is not supported as a valid option for COPY option \"",
              name, "\""));
  }
}

const Value& GetRequiredArg(const Identifier& name,
                            const std::vector<Value>& arg) {
  if (arg.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(absl::AsciiStrToUpper(name.GetIdentifierName()),
                            " cannot be empty"));
  }
  CheckOptionNotNull(name, arg[0]);
  return arg[0];
}

bool GetBooleanArg(const Identifier& name, const std::vector<Value>& arg) {
  return arg.empty() || GetRequiredArg(name, arg)
                          .DefaultCastAs(LogicalType::BOOLEAN)
                          .GetValue<bool>();
}

}  // namespace

BoundStatement Binder::BindNode(CopyQueryNode& node) {
  CopyStatement statement;
  statement.info = std::move(node.info);
  return Bind(statement, CopyToType::COPY_TO_FILE);
}

irs::containers::FlatHashMap<std::string, CopyOption>
Binder::GetFullCopyOptionsList(const CopyFunction& function,
                               CopyOptionMode mode) {
  irs::containers::FlatHashMap<std::string, CopyOption> options;
  if (function.copy_options) {
    CopyOptionsInput input{options};
    function.copy_options(context, input);
  }
  if (mode != CopyOptionMode::READ_WRITE) {
    absl::erase_if(options, [&](const auto& known) {
      return known.second.mode != CopyOptionMode::READ_WRITE &&
             known.second.mode != mode;
    });
  }
  if (mode != CopyOptionMode::READ_ONLY) {
    AddGenericCopyOptions(options);
  }
  return options;
}

void Binder::AddGenericCopyOptions(
  irs::containers::FlatHashMap<std::string, CopyOption>& options) {
  static constexpr std::pair<std::string_view, LogicalTypeId> kOptions[] = {
    {"use_tmp_file", LogicalTypeId::BOOLEAN},
    {"overwrite_or_ignore", LogicalTypeId::BOOLEAN},
    {"overwrite", LogicalTypeId::BOOLEAN},
    {"append", LogicalTypeId::BOOLEAN},
    {"filename_pattern", LogicalTypeId::VARCHAR},
    {"file_extension", LogicalTypeId::VARCHAR},
    {"per_thread_output", LogicalTypeId::BOOLEAN},
    {"batch_size", LogicalTypeId::UBIGINT},
    {"batch_size_bytes", LogicalTypeId::ANY},
    {"batches_per_file", LogicalTypeId::UBIGINT},
    {"row_group_size", LogicalTypeId::UBIGINT},
    {"row_group_size_bytes", LogicalTypeId::ANY},
    {"row_groups_per_file", LogicalTypeId::UBIGINT},
    {"file_size_bytes", LogicalTypeId::ANY},
    {"partition_by", LogicalTypeId::ANY},
    {"order_by", LogicalTypeId::ANY},
    {"return_files", LogicalTypeId::BOOLEAN},
    {"preserve_order", LogicalTypeId::BOOLEAN},
    {"return_stats", LogicalTypeId::BOOLEAN},
    {"write_partition_columns", LogicalTypeId::BOOLEAN},
    {"write_empty_file", LogicalTypeId::BOOLEAN},
    {"hive_file_pattern", LogicalTypeId::BOOLEAN},
    {"compression_level", LogicalTypeId::BIGINT},
  };
  for (const auto& [name, type] : kOptions) {
    options[name] = {.type = type, .mode = CopyOptionMode::WRITE_ONLY};
  }
}

void Binder::CheckCopyOptions(
  const irs::containers::FlatHashMap<std::string, CopyOption>& known,
  CopyInfo& info) {
  const auto mode =
    info.is_from ? CopyOptionMode::READ_ONLY : CopyOptionMode::WRITE_ONLY;
  for (auto* given_option : irs::containers::EntriesByKey(info.options)) {
    auto& [name, values] = *given_option;
    const auto entry = known.find(name);
    if (entry == known.end()) {
      std::vector<std::string> names;
      names.reserve(known.size());
      for (const auto& [other, option] : known) {
        names.push_back(other);
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(
          "Unrecognized option \"", name, "\" for ", info.format, "\n",
          StringUtil::CandidatesMessage(
            StringUtil::TopNJaroWinkler(names, name), "Candidate options")));
    }
    const auto refuse = [&](const auto&... why) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Copy option \"", name, "\" ", why...));
    };
    const auto& option = entry->second;
    if (option.mode != CopyOptionMode::READ_WRITE && option.mode != mode) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Option \"", name, "\" is not supported for ",
                              info.is_from ? "reading - only for writing"
                                           : "writing - only for reading"));
    }
    const auto& type = option.type;
    if (type.id() == LogicalTypeId::ANY ||
        (values.empty() && type.id() == LogicalTypeId::BOOLEAN)) {
      continue;
    }
    if (values.empty()) {
      refuse("requires an argument of type ", type.ToString());
    }
    if (values.size() > 1) {
      refuse("did not expect a list as argument");
    }
    auto& value = values.front();
    CheckOptionNotNull(name, value);
    const auto& given = value.type();
    if (type == given) {
      continue;
    }
    const bool can_cast =
      given.id() == LogicalTypeId::VARCHAR ||
      (type.IsNumeric() && given.IsNumeric()) ||
      (type.id() == LogicalTypeId::BOOLEAN && given.IsIntegral()) ||
      CastFunctionSet::Get().ImplicitCastCost(given, type) >= 0;
    auto cast = can_cast ? value.TryCastAs(context, type) : std::nullopt;
    if (!cast) {
      refuse("expected an argument of type ", type.ToString(),
             " - the argument \"", value.ToString(), "\" of type ",
             given.ToString(), " could not be cast as this type");
    }
    value = std::move(*cast);
  }
}

static std::vector<std::unique_ptr<Expression>> CopySelectColumns(
  const BoundStatement& select_node) {
  auto bindings = select_node.plan->GetColumnBindings();
  std::vector<std::unique_ptr<Expression>> select_list;
  select_list.reserve(select_node.names.size());
  for (idx_t i = 0; i < select_node.names.size(); i++) {
    select_list.push_back(std::make_unique<BoundColumnRefExpression>(
      select_node.names[i], select_node.types[i], bindings[i]));
  }
  return select_list;
}

static void ProjectCopySelect(
  Binder& binder, BoundStatement& select_node,
  std::vector<BoundOrderByNode>& orders,
  std::vector<std::unique_ptr<Expression>> select_list) {
  const auto written = select_list.size();
  SDB_ASSERT(written == select_node.names.size());
  for (idx_t i = 0; i < written; i++) {
    select_list[i]->SetAlias(select_node.names[i]);
  }
  const auto columns = select_node.plan->GetColumnBindings();
  for (auto& order : orders) {
    ExpressionIterator::VisitExpressionClassMutable(
      order.expression, ExpressionClass::BOUND_REF,
      [&](std::unique_ptr<Expression>& input) {
        const auto index = downCast<BoundReferenceExpression>(*input).Index();
        input = std::make_unique<BoundColumnRefExpression>(
          input->GetReturnType(), columns[index]);
      });
    auto key = std::make_unique<BoundReferenceExpression>(
      order.expression->GetReturnType(), select_list.size());
    select_list.push_back(std::exchange(order.expression, std::move(key)));
  }
  auto projection = std::make_unique<LogicalProjection>(
    binder.GenerateTableIndex(), std::move(select_list),
    std::move(select_node.plan));
  projection->ResolveOperatorTypes();
  select_node.types.assign(projection->types.begin(),
                           projection->types.begin() + written);
  select_node.plan = std::move(projection);
}

static idx_t CheckSizeArg(const Identifier& name, idx_t size) {
  if (size == DConstants::INVALID_INDEX) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(absl::AsciiStrToUpper(name.GetIdentifierName()),
                            " value ", size, " is too large"));
  }
  return size;
}

static idx_t ParseBytesArg(const Identifier& name, const Value& arg) {
  if (arg.type().id() == LogicalTypeId::VARCHAR) {
    return CheckSizeArg(name, RuntimeConfig::ParseMemoryLimit(arg.ToString()));
  }
  auto cast_arg = arg.DefaultTryCastAs(LogicalType::UBIGINT);
  if (!cast_arg) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Unable to parse bytes from \"", arg.ToString(),
              "\" for copy option \"",
              absl::AsciiStrToUpper(name.GetIdentifierName()), "\" "));
  }
  return CheckSizeArg(name, cast_arg->GetValue<idx_t>());
}

struct CopyToParsedOptions {
  std::optional<bool> use_tmp_file;
  std::optional<CopyOverwriteMode> overwrite_mode;
  std::optional<bool> per_thread_output;
  std::optional<bool> write_partition_columns;
  std::optional<FilenamePattern> filename_pattern;
  optional_idx batch_size;
  optional_idx batch_size_bytes;
  optional_idx file_size_bytes;
  optional_idx batches_per_file;
  std::vector<idx_t> partition_cols;
  std::vector<BoundOrderByNode> order_columns;
  std::optional<bool> write_empty_file;
  std::optional<bool> hive_file_pattern;
  std::optional<PreserveOrderType> preserve_order;
  std::optional<CopyFunctionReturnType> return_type;
  std::unique_ptr<ParsedExpression> partition_path;

  bool UserSetUseTmpFile() const { return use_tmp_file.has_value(); }

  bool PerThreadOutput() const { return per_thread_output.value_or(false); }

  bool WritePartitionColumns() const {
    return write_partition_columns.value_or(false);
  }

  bool WriteEmptyFile() const { return write_empty_file.value_or(true); }

  bool HiveFilePattern() const { return hive_file_pattern.value_or(true); }

  PreserveOrderType PreserveOrder() const {
    return preserve_order.value_or(PreserveOrderType::AUTOMATIC);
  }

  CopyOverwriteMode OverwriteMode() const {
    return overwrite_mode.value_or(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT);
  }

  FilenamePattern GetFilenamePattern() const {
    return filename_pattern.value_or(FilenamePattern());
  }

  CopyFunctionReturnType ReturnType() const {
    return return_type.value_or(CopyFunctionReturnType::CHANGED_ROWS);
  }

  void SetFilenamePattern(const std::string& pattern) {
    FilenamePattern result;
    result.SetFilenamePattern(pattern);
    filename_pattern = std::move(result);
  }

  void SetReturnType(CopyFunctionReturnType return_type_p) {
    if (return_type && *return_type != return_type_p) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Can only set one of RETURN_FILES or RETURN_STATS for COPY"));
    }
    return_type = return_type_p;
  }

  bool Rotate() const {
    return file_size_bytes.IsValid() || batches_per_file.IsValid();
  }

  bool Partitioned() const { return !partition_cols.empty(); }

  bool PartitionedOrOrdered() const {
    return Partitioned() || !order_columns.empty();
  }
};

struct CopyToResolvedOptions {
  CopyTempFile temp_file = CopyTempFile::IfFileExists;
  CopyOverwriteMode overwrite_mode = CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
  bool per_thread_output = false;
  bool write_partition_columns = false;
  bool write_empty_file = true;
  bool hive_file_pattern = true;
  PreserveOrderType preserve_order = PreserveOrderType::AUTOMATIC;
  CopyFunctionReturnType return_type = CopyFunctionReturnType::CHANGED_ROWS;
  FilenamePattern filename_pattern;
  optional_idx batch_size;
  optional_idx batch_size_bytes;
  optional_idx file_size_bytes;
  optional_idx batches_per_file;
  std::vector<idx_t> partition_cols;
  std::vector<BoundOrderByNode> order_columns;
  //! Unbound, as it is bound against the partition columns
  std::unique_ptr<ParsedExpression> partition_path;

  bool Rotate() const {
    return file_size_bytes.IsValid() || batches_per_file.IsValid();
  }

  bool Partitioned() const { return !partition_cols.empty(); }

  bool PartitionedOrOrdered() const {
    return Partitioned() || !order_columns.empty();
  }
};

static CopyTempFile ResolveTempFile(const std::string& file_path,
                                    const CopyToParsedOptions& options) {
  if (FileSystem::IsRemoteFile(file_path)) {
    return CopyTempFile::Never;
  }
  if (options.use_tmp_file) {
    return *options.use_tmp_file ? CopyTempFile::Always : CopyTempFile::Never;
  }
  const bool writes_one_file = !options.Rotate() &&
                               !options.PerThreadOutput() &&
                               !options.PartitionedOrOrdered();
  return writes_one_file && file_path != "/dev/stdout"
           ? CopyTempFile::IfFileExists
           : CopyTempFile::Never;
}

static CopyToResolvedOptions ResolveCopyToOptions(const std::string& file_path,
                                                  CopyToParsedOptions options) {
  CopyToResolvedOptions result;
  result.temp_file = ResolveTempFile(file_path, options);
  result.overwrite_mode = options.OverwriteMode();
  result.filename_pattern = options.GetFilenamePattern();
  result.per_thread_output = options.PerThreadOutput();
  result.batch_size = options.batch_size;
  result.batch_size_bytes = options.batch_size_bytes;
  result.file_size_bytes = options.file_size_bytes;
  result.batches_per_file = options.batches_per_file;
  result.partition_cols = std::move(options.partition_cols);
  result.order_columns = std::move(options.order_columns);
  result.write_partition_columns = options.WritePartitionColumns();
  result.write_empty_file = options.WriteEmptyFile();
  result.hive_file_pattern = options.HiveFilePattern();
  result.preserve_order = options.PreserveOrder();
  result.return_type = options.ReturnType();
  result.partition_path = std::move(options.partition_path);
  return result;
}

static void ValidateCopyToOptionCombinations(const CopyToParsedOptions& options,
                                             const CopyFunction& function,
                                             const std::string& format) {
  if (options.OverwriteMode() == CopyOverwriteMode::COPY_APPEND &&
      !options.GetFilenamePattern().HasUUID()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("APPEND mode requires a {uuid} label in filename_pattern"));
  }
  if (options.UserSetUseTmpFile() && options.PerThreadOutput()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Can't combine USE_TMP_FILE and PER_THREAD_OUTPUT for COPY"));
  }
  if (options.UserSetUseTmpFile() && options.Rotate()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Can't combine USE_TMP_FILE and "
                            "FILE_SIZE_BYTES/BATCHES_PER_FILE for COPY"));
  }
  if (options.UserSetUseTmpFile() && options.Partitioned()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Can't combine USE_TMP_FILE and PARTITIONED BY for COPY"));
  }
  if (options.UserSetUseTmpFile() && !options.order_columns.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Can't combine USE_TMP_FILE and ORDER BY for COPY"));
  }
  if (options.PerThreadOutput() && options.Partitioned()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Can't combine PER_THREAD_OUTPUT and PARTITIONED BY for COPY"));
  }
  if (options.PerThreadOutput() && !options.order_columns.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Can't combine PER_THREAD_OUTPUT and ORDER BY for COPY"));
  }
  if (options.Rotate() && (!function.prepare_batch || !function.flush_batch)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "Can't use file rotation (e.g., ROW_GROUPS_PER_FILE) with FORMAT ",
        SQLQuotedIdentifier::ToString(function.name)));
  }
  if (!options.WriteEmptyFile()) {
    if (options.PerThreadOutput()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Can't combine WRITE_EMPTY_FILE false with PER_THREAD_OUTPUT"));
    }
    if (options.Partitioned()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Can't combine WRITE_EMPTY_FILE false with PARTITIONED BY"));
    }
    if (!options.order_columns.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Can't combine WRITE_EMPTY_FILE false with ORDER BY"));
    }
  }
  if (options.partition_path) {
    if (!options.Partitioned()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("PARTITION_PATH requires PARTITION_BY"));
    }
    if (options.hive_file_pattern) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Can't combine HIVE_FILE_PATTERN and PARTITION_PATH for COPY"));
    }
  }
  if (options.ReturnType() == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS &&
      !function.copy_to_get_written_statistics) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("RETURN_STATS is not supported for the \"", format,
                            "\" copy format"));
  }
}

static void ValidateCopyToOutputColumns(const CopyToResolvedOptions& options,
                                        idx_t column_count) {
  if (!options.write_partition_columns &&
      options.partition_cols.size() == column_count) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("No column to write as all columns are specified "
                            "as partition columns. WRITE_PARTITION_COLUMNS "
                            "option can be used to write partition columns."));
  }
}

//! Binds the PARTITION_PATH expression, which may only reference partition
//! columns. Partition column i (in PARTITION_BY order) is bound as reference i.
class PartitionPathBinder : public ExpressionBinder {
 public:
  PartitionPathBinder(Binder& binder, ClientContext& context,
                      const std::vector<Identifier>& names,
                      const std::vector<LogicalType>& types,
                      const std::vector<idx_t>& partition_columns)
    : ExpressionBinder(binder, context),
      names(names),
      types(types),
      partition_columns(partition_columns) {
    target_type = LogicalType::VARCHAR;
  }

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression) override {
    auto& expr = *expr_ptr;
    switch (expr.GetExpressionClass()) {
      case ExpressionClass::WINDOW:
        return BIND_ERROR(
          ERR_CODE(ERRCODE_WINDOWING_ERROR),
          ERR_MSG("window functions are not allowed in PARTITION_PATH"),
          CURSOR_POS(expr));
      case ExpressionClass::SUBQUERY:
        return BIND_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("cannot use subquery in PARTITION_PATH"),
                          CURSOR_POS(expr));
      case ExpressionClass::COLUMN_REF:
        if (IsArgumentReference(downCast<ColumnRefExpression>(expr))) {
          return ExpressionBinder::BindExpression(expr_ptr, depth,
                                                  root_expression);
        }
        return BindColumnReference(downCast<ColumnRefExpression>(expr));
      default:
        return ExpressionBinder::BindExpression(expr_ptr, depth,
                                                root_expression);
    }
  }

  BindResult BindLambdaFunction(FunctionExpression& expr,
                                const sdb::catalog::Object& function,
                                idx_t depth) override {
    return BIND_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("lambda functions are not allowed in PARTITION_PATH"),
      CURSOR_POS(expr));
  }

  std::string UnsupportedAggregateMessage() override {
    return "aggregate functions are not allowed in PARTITION_PATH";
  }

 private:
  BindResult BindColumnReference(ColumnRefExpression& col_ref) {
    if (col_ref.ColumnNames().size() == 1) {
      const auto& written = col_ref.GetColumnName();
      const auto column = FindName(
        partition_columns, written,
        [&](idx_t position) -> std::string_view { return names[position]; });
      if (column.is_ambiguous) {
        ThrowAmbiguousName(written, col_ref.GetQueryLocation());
      }
      if (column) {
        return BindResult(std::make_unique<BoundReferenceExpression>(
          Identifier(column.name), types[partition_columns[column.position]],
          column.position));
      }
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
      ERR_MSG("Column \"", absl::StrJoin(col_ref.ColumnNames(), "."),
              "\" referenced in PARTITION_PATH is not a PARTITION_BY column"),
      CURSOR_POS(col_ref));
  }

 private:
  const std::vector<Identifier>& names;
  const std::vector<LogicalType>& types;
  const std::vector<idx_t>& partition_columns;
};

BoundStatement Binder::BindCopyTo(CopyStatement& stmt,
                                  const CopyFunction& function,
                                  CopyToType copy_to_type) {
  if (function.plan) {
    // plan rewrite COPY TO
    auto result = function.plan(*this, stmt);
    // a rewrite that re-binds the COPY consumes PARTITION_PATH
    if (stmt.info && stmt.info->parsed_options.find("partition_path") !=
                       stmt.info->parsed_options.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("PARTITION_PATH is not supported for FORMAT \"",
                              stmt.info->format, "\""));
    }
    return result;
  }

  auto& copy_info = *stmt.info;
  // bind the select statement
  // preserve SQLNULL types from table functions (e.g. JSON reader null columns)
  // so file writers that support it can emit the correct null type (e.g.
  // parquet UNKNOWN/NullType)
  auto node_copy = copy_info.select_statement->Copy();
  auto select_node = Bind(*node_copy);

  if (!function.copy_to_bind) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("COPY TO is not supported for FORMAT \"",
                            stmt.info->format, "\""));
  }

  CopyToParsedOptions parsed_options;
  auto partition_path_entry = stmt.info->parsed_options.find("partition_path");
  if (partition_path_entry != stmt.info->parsed_options.end()) {
    parsed_options.partition_path = std::move(partition_path_entry->second);
    stmt.info->parsed_options.erase(partition_path_entry);
  }
  CopyFunctionBindInput bind_input{.info = *stmt.info,
                                   .file_extension = function.extension};

  auto original_options = stmt.info->options;
  stmt.info->options.clear();
  for (auto& [option_name, option_values] : original_options) {
    if (option_name == "use_tmp_file") {
      parsed_options.use_tmp_file = GetBooleanArg(option_name, option_values);
    } else if (option_name == "overwrite_or_ignore" ||
               option_name == "overwrite" || option_name == "append") {
      if (parsed_options.overwrite_mode) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG(
            "Can only set one of OVERWRITE_OR_IGNORE, OVERWRITE or APPEND"));
      }

      auto boolean = GetBooleanArg(option_name, option_values);
      if (boolean) {
        if (option_name == "overwrite_or_ignore") {
          parsed_options.overwrite_mode =
            CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
        } else if (option_name == "overwrite") {
          parsed_options.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE;
        } else if (option_name == "append") {
          if (!parsed_options.filename_pattern) {
            parsed_options.SetFilenamePattern("{uuid}");
          }
          parsed_options.overwrite_mode = CopyOverwriteMode::COPY_APPEND;
        }
      } else {
        parsed_options.overwrite_mode =
          CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
      }
    } else if (option_name == "filename_pattern") {
      parsed_options.SetFilenamePattern(
        GetRequiredArg(option_name, option_values)
          .CastAs(context, LogicalType::VARCHAR)
          .GetValue<std::string>());
    } else if (option_name == "file_extension") {
      bind_input.file_extension = GetRequiredArg(option_name, option_values)
                                    .CastAs(context, LogicalType::VARCHAR)
                                    .GetValue<std::string>();
    } else if (option_name == "per_thread_output") {
      parsed_options.per_thread_output =
        GetBooleanArg(option_name, option_values);
    } else if (option_name == "batch_size" || option_name == "row_group_size") {
      parsed_options.batch_size = CheckSizeArg(
        option_name,
        GetRequiredArg(option_name, option_values).GetValue<uint64_t>());
    } else if (option_name == "batch_size_bytes" ||
               option_name == "row_group_size_bytes") {
      parsed_options.batch_size_bytes =
        ParseBytesArg(option_name, GetRequiredArg(option_name, option_values));
    } else if (option_name == "file_size_bytes") {
      const auto& file_size_bytes = GetRequiredArg(option_name, option_values);
      if (!function.file_size_bytes) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("FILE_SIZE_BYTES not implemented for ",
                                SQLQuotedIdentifier::ToString(function.name)));
      }
      parsed_options.file_size_bytes =
        ParseBytesArg(option_name, file_size_bytes);
    } else if (option_name == "batches_per_file" ||
               option_name == "row_groups_per_file") {
      parsed_options.batches_per_file = CheckSizeArg(
        option_name,
        GetRequiredArg(option_name, option_values).GetValue<uint64_t>());
      if (parsed_options.batches_per_file.GetIndex() == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "BATCHES_PER_FILE/ROW_GROUPS_PER_FILE must be greater than 0"));
      }
    } else if (option_name == "partition_by") {
      auto converted = ConvertVectorToValue(std::move(option_values));
      parsed_options.partition_cols =
        ParseColumnsOrdered(converted, select_node.names, option_name);
    } else if (option_name == "order_by") {
      parsed_options.order_columns =
        ParseOrderByColumns(*this, option_values, select_node);
    } else if (option_name == "return_files") {
      if (GetBooleanArg(option_name, option_values)) {
        parsed_options.SetReturnType(
          CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST);
      }
    } else if (option_name == "preserve_order") {
      if (GetBooleanArg(option_name, option_values)) {
        parsed_options.preserve_order = PreserveOrderType::PRESERVE_ORDER;
      } else {
        parsed_options.preserve_order = PreserveOrderType::DONT_PRESERVE_ORDER;
      }
    } else if (option_name == "return_stats") {
      if (GetBooleanArg(option_name, option_values)) {
        parsed_options.SetReturnType(
          CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
      }
    } else if (option_name == "write_partition_columns") {
      parsed_options.write_partition_columns =
        GetBooleanArg(option_name, option_values);
    } else if (option_name == "write_empty_file") {
      parsed_options.write_empty_file =
        GetBooleanArg(option_name, option_values);
    } else if (option_name == "hive_file_pattern") {
      parsed_options.hive_file_pattern =
        GetBooleanArg(option_name, option_values);
    } else {
      stmt.info->options[option_name] = option_values;
    }
  }

  ValidateCopyToOptionCombinations(parsed_options, function, stmt.info->format);
  auto resolved_options =
    ResolveCopyToOptions(stmt.info->file_path, std::move(parsed_options));

  if (function.written_type) {
    auto select_list = CopySelectColumns(select_node);
    bool changed = false;
    for (idx_t i = 0; i < select_list.size(); i++) {
      const auto& type = select_node.types[i];
      const auto written =
        TypeVisitor::Replace(type, [&](const LogicalType& part) {
          return function.written_type(context, part, copy_to_type);
        });
      if (written != type) {
        select_list[i] = BoundCastExpression::AddCastToType(
          context, std::move(select_list[i]), written, false);
        changed = true;
      }
    }
    if (changed) {
      ProjectCopySelect(*this, select_node, resolved_options.order_columns,
                        std::move(select_list));
    }
  }

  if (function.copy_to_select) {
    CopyToSelectInput input = {context, stmt.info->options,
                               CopySelectColumns(select_node), copy_to_type};
    auto new_select_list = function.copy_to_select(input);
    if (!new_select_list.empty()) {
      ProjectCopySelect(*this, select_node, resolved_options.order_columns,
                        std::move(new_select_list));
    }
  }

  auto unique_column_names = select_node.names;
  QueryResult::DeduplicateColumns(unique_column_names);
  auto file_path = stmt.info->file_path;

  ValidateCopyToOutputColumns(resolved_options, select_node.names.size());

  const auto written = [&]<typename T>(std::vector<T> columns) {
    if (resolved_options.write_partition_columns ||
        resolved_options.partition_cols.empty()) {
      return columns;
    }
    std::vector<T> kept;
    kept.reserve(columns.size());
    for (idx_t i = 0; i < columns.size(); i++) {
      if (!absl::c_linear_search(resolved_options.partition_cols, i)) {
        kept.push_back(std::move(columns[i]));
      }
    }
    return kept;
  };
  bind_input.query_names = written(select_node.names);
  auto function_data =
    function.copy_to_bind(context, bind_input, written(unique_column_names),
                          written(select_node.types));

  if (function.copy_to_order) {
    auto orders = function.copy_to_order(
      context, *function_data, written(CopySelectColumns(select_node)));
    if (!orders.empty()) {
      auto order = std::make_unique<LogicalOrder>(std::move(orders));
      order->children.push_back(std::move(select_node.plan));
      select_node.plan = std::move(order);
    }
  }

  std::unique_ptr<Expression> partition_path_expression;
  if (resolved_options.partition_path) {
    PartitionPathBinder partition_path_binder(*this, context, select_node.names,
                                              select_node.types,
                                              resolved_options.partition_cols);
    partition_path_expression =
      partition_path_binder.Bind(resolved_options.partition_path);
    if (partition_path_expression->HasParameter()) {
      throw irs::ParameterNotResolved{};
    }
  }

  // now create the copy information
  auto copy = std::make_unique<LogicalCopyToFile>(
    function, std::move(function_data), std::move(stmt.info),
    GenerateTableIndex());
  copy->file_path = file_path;
  copy->temp_file = resolved_options.temp_file;
  copy->overwrite_mode = resolved_options.overwrite_mode;
  copy->filename_pattern = resolved_options.filename_pattern;
  copy->file_extension = bind_input.file_extension;
  copy->per_thread_output = resolved_options.per_thread_output;
  copy->batch_size = resolved_options.batch_size;
  copy->batch_size_bytes = resolved_options.batch_size_bytes;
  copy->batches_per_file = resolved_options.batches_per_file;
  copy->file_size_bytes = resolved_options.file_size_bytes;
  copy->rotate = resolved_options.Rotate();
  copy->partition_output = resolved_options.PartitionedOrOrdered();
  copy->write_partition_columns = resolved_options.write_partition_columns;
  copy->partition_columns = std::move(resolved_options.partition_cols);
  copy->write_empty_file = resolved_options.write_empty_file;
  copy->return_type = resolved_options.return_type;
  copy->preserve_order = resolved_options.preserve_order;
  copy->hive_file_pattern = resolved_options.hive_file_pattern;
  copy->order_columns = std::move(resolved_options.order_columns);
  copy->partition_path_expression = std::move(partition_path_expression);

  copy->names = unique_column_names;
  copy->query_names = select_node.names;
  copy->expected_types = select_node.types;
  if (select_node.plan->GetColumnBindings().size() !=
      select_node.types.size()) {
    for (const auto& order : copy->order_columns) {
      copy->expected_types.push_back(order.expression->GetReturnType());
    }
  }

  copy->AddChild(std::move(select_node.plan));

  auto& properties = GetStatementProperties();
  switch (copy->return_type) {
    case CopyFunctionReturnType::CHANGED_ROWS:
      properties.return_type = StatementReturnType::CHANGED_ROWS;
      break;
    case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST:
    case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS:
      properties.return_type = StatementReturnType::QUERY_RESULT;
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown CopyFunctionReturnType"));
  }

  // This must be set
  if (!copy->batch_size.IsValid() && copy->function.desired_batch_size) {
    copy->batch_size =
      copy->function.desired_batch_size(context, *copy->bind_data);
  }

  BoundStatement result;
  result.names = GetCopyFunctionReturnNames(copy->return_type);
  result.types = GetCopyFunctionReturnLogicalTypes(copy->return_type);
  result.plan = std::move(copy);

  return result;
}

BoundStatement Binder::BindCopyFrom(CopyStatement& statement,
                                    const CopyFunction& function) {
  auto& info = *statement.info;
  if (info.table.name.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("COPY FROM requires a table name to be specified"));
  }
  if (!function.copy_from_bind) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("COPY FROM is not supported for FORMAT \"", info.format, "\""));
  }
  InsertQueryNode insert;
  insert.overriding = InsertOverriding::SYSTEM_VALUE;
  insert.qualified_name = info.table;
  auto target = BindInsertTarget(insert);
  const auto columns = info.select_list.empty()
                         ? target.Writable()
                         : BindInsertColumns(target, info.select_list);
  std::vector<Identifier> names;
  std::vector<LogicalType> types;
  names.reserve(columns.size());
  types.reserve(columns.size());
  for (const auto column : columns) {
    if (target.IsGenerated(column)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                      ERR_MSG("column \"", target.columns[column].name,
                              "\" is a generated column"),
                      ERR_DETAIL("Generated columns cannot be used in COPY."));
    }
    names.emplace_back(target.columns[column].name);
    types.push_back(*target.columns[column].type);
  }
  insert.columns = names;

  auto scan = function.copy_from_function;
  CopyFromFunctionBindInput input{
    .info = info,
    .tf = scan,
    .relation = target.relation,
    .binder = *this,
  };
  auto bind_data = function.copy_from_bind(context, input, names, types);
  const auto index = GenerateTableIndex();
  auto get = std::make_unique<LogicalGet>(index, BoundTableFunction{scan},
                                          std::move(bind_data), types, names);
  for (size_t i = 0; i < types.size(); ++i) {
    get->AddColumnId(i);
  }
  auto source = CreateBinder(context, this);
  source->bind_context.AddGenericBinding(index, Identifier{target.name}, names,
                                         types);
  BoundStatement read{
    .plan = std::move(get),
    .types = std::move(types),
    .names = std::move(names),
  };
  auto rows = SelectNode::AllOf(
    std::make_unique<BoundRefWrapper>(std::move(read), std::move(source)));
  rows->where_clause = std::move(info.where_clause);
  insert.select_statement = std::make_unique<SelectStatement>(std::move(rows));
  return BindInsert(insert, std::move(target));
}

std::vector<Value> BindCopyOption(ClientContext& context,
                                  TableFunctionBinder& option_binder,
                                  const Identifier& name,
                                  std::unique_ptr<ParsedExpression>& expr) {
  std::vector<Value> result;
  if (!expr) {
    return result;
  }
  if (expr->GetExpressionType() == ExpressionType::STAR) {
    auto& star = downCast<StarExpression>(*expr);
    // for compatibility with previous copy implementation - turn a raw * into a
    // * string literal
    if (star.RelationName().empty() && star.ExcludeList().empty() &&
        star.ReplaceList().empty() && star.RenameList().empty() &&
        !star.Expression() && !star.IsColumns()) {
      result.emplace_back("*");
      return result;
    }
  }
  static const identifier_set_t column_options{"partition_by", "force_quote",
                                               "force_not_null", "force_null"};
  const bool names_columns = column_options.contains(name);

  if (names_columns) {
    //! When binding an option that names columns, we don't want to resolve a
    //! column reference to a SQLValueFunction (like 'user')
    option_binder.DisableSQLValueFunctions();
  }
  auto bound_expr = option_binder.Bind(expr);
  if (bound_expr->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (names_columns) {
    option_binder.EnableSQLValueFunctions();
  }

  auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr, true);
  CheckOptionNotNull(name, val);
  if (val.type().id() == LogicalTypeId::TUPLE) {
    // unpack unnamed structs (tuples) into a list of options
    return StructValue::GetChildren(val);
  }
  result.push_back(std::move(val));
  return result;
}

namespace {

constexpr const char* DATA_FILE_FORMATS[] = {
  "arrow", "arrows",   "avro", "fgb",    "geojson", "geojsonl", "gpkg", "json",
  "jsonl", "markdown", "md",   "ndjson", "parquet", "shp",      "xlsx"};

bool IsDataFileFormat(const std::string& format) {
  for (auto name : DATA_FILE_FORMATS) {
    if (format == name) {
      return true;
    }
  }
  return false;
}

const CopyFunction& FormatOf(const sdb::catalog::Lookup& lookup,
                             const CopyInfo& info) {
  using sdb::catalog::CopyFormatDefinition;
  using sdb::catalog::NameSet;
  const QualifiedName name{Identifier{info.format}};
  const sdb::catalog::Asked asked{.name = name};
  if (!info.is_format_auto_detected || IsDataFileFormat(info.format)) {
    return lookup.Get(NameSet::CopyFormats, asked)
      .As<CopyFormatDefinition>()
      .function;
  }
  const auto* format = lookup.Find(NameSet::CopyFormats, asked);
  return format ? format->As<CopyFormatDefinition>().function
                : sdb::catalog::Builtins::Get()
                    .Get<CopyFormatDefinition>("text")
                    .function;
}

}  // namespace

void Binder::BindCopyOptions(CopyInfo& info) {
  TableFunctionBinder option_binder(*this, context, "Copy", "Copy options",
                                    true);
  bool resolved_path_expression = info.file_path_expression != nullptr;
  if (info.file_path_expression) {
    auto inputs = BindCopyOption(context, option_binder, "filename",
                                 info.file_path_expression);
    if (inputs.size() != 1 || inputs[0].type().id() != LogicalTypeId::VARCHAR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("Unsupported parameter type for filename: "
                              "expected e.g. TARGET 'file.parquet'"));
    }
    if (!info.file_path.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Both a file path and a file path expression were provided for "
                "COPY - only one of the two can be provided"));
    }
    info.file_path = inputs[0].ToString();
    info.file_path_expression.reset();
  }
  std::unique_ptr<ParsedExpression> partition_path;
  for (auto& [option_name, option_expr] : info.parsed_options) {
    if (option_name == "partition_path") {
      // bound later against the partition columns
      if (!option_expr) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("PARTITION_PATH expects an expression"));
      }
      partition_path = std::move(option_expr);
      continue;
    }
    auto inputs =
      BindCopyOption(context, option_binder, option_name, option_expr);
    if (option_name == "format") {
      // format specifier: interpret this option
      if (inputs.size() != 1 ||
          inputs[0].type().id() != LogicalTypeId::VARCHAR) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Unsupported parameter type for FORMAT: "
                                "expected e.g. FORMAT 'csv', 'parquet'"));
      }
      info.format = absl::AsciiStrToLower(inputs[0].ToString());
      info.is_format_auto_detected = false;
      continue;
    }
    info.options[option_name] = std::move(inputs);
  }
  // An expression source (e.g. getvariable()) only resolves to a path here, so
  // the parse-time format guess can be wrong (it defaults to "text" for an
  // unknown path). Re-derive from the resolved extension when the user didn't
  // specify a format. Limit this to a just-resolved path expression: a concrete
  // path is already resolved at parse, and a format plan re-binding its
  // rewritten statement (e.g. JSON COPY routed through the CSV writer) relies
  // on the format it set surviving this pass.
  if (resolved_path_expression && info.is_format_auto_detected) {
    auto derived = FormatOfPath(info.file_path);
    if (!derived.empty()) {
      info.format = derived;
    }
  }
  // Whether an unqualified CSV write gets a header line. Decided here because
  // this is the first point where the format is known for every target shape --
  // a path that only resolves during binding (a parameter or getvariable())
  // included -- so all of them agree.
  if (!info.is_from && info.format == "csv") {
    const auto [header, is_new] = info.options.try_emplace("header");
    if (is_new) {
      header->second.push_back(Value::BOOLEAN(false));
    }
  }
  info.parsed_options.clear();
  if (partition_path) {
    info.parsed_options["partition_path"] = std::move(partition_path);
  }
}

BoundStatement Binder::Bind(CopyStatement& statement, CopyToType type) {
  auto& info = *statement.info;
  BindCopyOptions(info);
  const sdb::ConnectionContext::AccessScope scope{
    .role = &ActsAs(),
    .properties = &GetStatementProperties(),
  };
  const sdb::ConnectionContext::AccessScopeGuard guard{context, scope};
  sdb::ConnectionContext::Get(context).CheckFileAccess(
    info.file_path, info.is_from ? RoleCapability::ReadServerFiles
                                 : RoleCapability::WriteServerFiles);
  if (info.is_from && info.parsed_options.contains("partition_path")) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Option partition_path is not supported for "
                            "reading - only for writing"));
  }

  if (!info.is_from) {
    info.select_statement = info.TakeSource();
  }

  const auto& function = FormatOf(GetLookup(), info);
  NormalizeCopyErrorOptions(function.name, info.options);
  if (function.copy_options) {
    CheckCopyOptions(
      GetFullCopyOptionsList(function, CopyOptionMode::READ_WRITE), info);
  }
  auto& properties = GetStatementProperties();
  properties.result_eagerness = ResultEagerness::FORCED;
  properties.return_type = StatementReturnType::CHANGED_ROWS;
  return info.is_from ? BindCopyFrom(statement, function)
                      : BindCopyTo(statement, function, type);
}

}  // namespace duckdb
