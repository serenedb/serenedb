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

#include "server/planner/index/form.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_type.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/tokenizer/config.hpp"
#include "server/catalog/tokenizer/tsdictionary.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/search/tokenizer_functions.hpp"
#include "server/optimizer/search/scorer_options.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/planner/index/expression.hpp"
#include "server/planner/index/options.hpp"
#include "server/planner/index/view_fast_path.hpp"
#include "server/storage/index_terms.hpp"
#include "server/storage/store_options.hpp"

namespace sdb::connector {
namespace {

using catalog::Oid;
using catalog::TableDefinition;
using search::PkColumnKind;

constexpr std::string_view kStorePkOption = "store_pk";
constexpr irs::field_id kNumbersOfExpression = 8;

bool IsGeo(const catalog::IndexKey& key, const duckdb::LogicalType& type) {
  return key.method == catalog::kGeoKeyMethod ||
         (key.method.empty() && key.dictionary == 0 &&
          duckdb::GeoType::IsGeo(type));
}

bool ReadsCatalog(const duckdb::Expression& expression) {
  if (duckdb::TypeVisitor::Contains(expression.GetReturnType(),
                                    irs::pg::IsRegLike)) {
    return true;
  }
  if (expression.GetExpressionClass() ==
      duckdb::ExpressionClass::BOUND_LAMBDA) {
    return ReadsCatalog(
      *irs::utils::downCast<duckdb::BoundLambdaExpression>(expression)
         .LambdaExpr());
  }
  return duckdb::ExpressionIterator::AnyChild(expression, ReadsCatalog);
}

void EvaluateConstants(duckdb::ClientContext& context,
                       const duckdb::Expression& expression) {
  if (expression.GetExpressionClass() ==
      duckdb::ExpressionClass::BOUND_LAMBDA) {
    EvaluateConstants(
      context, *irs::utils::downCast<duckdb::BoundLambdaExpression>(expression)
                  .LambdaExpr());
    return;
  }
  if (expression.IsFoldable()) {
    if (expression.GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_CONSTANT) {
      duckdb::ExpressionExecutor::EvaluateScalar(context, expression);
    }
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expression, [&](const duckdb::Expression& child) {
      EvaluateConstants(context, child);
    });
}

void CheckExpression(duckdb::ClientContext& context,
                     const duckdb::Expression& expression) {
  if (ReadsCatalog(expression)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
      ERR_MSG("Index keys cannot convert to or from reg* types: the "
              "conversion reads the catalog."),
      ERR_HINT("Index the OID column and compare it with a reg* value, such "
               "as oid_column = 'name'::regclass."));
  }
  if (!duckdb::ExpressionIterator::AnyExpression<
        duckdb::BoundColumnRefExpression>(
        expression,
        [](const duckdb::BoundColumnRefExpression&) { return true; })) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                    ERR_MSG("indexed expression must reference at least one "
                            "base table column"));
  }
  EvaluateConstants(context, expression);
}

bool CanBeStored(const duckdb::LogicalType& type) {
  using enum duckdb::LogicalTypeId;
  switch (type.id()) {
    case SQLNULL:
    case BOOLEAN:
    case TINYINT:
    case SMALLINT:
    case INTEGER:
    case BIGINT:
    case UTINYINT:
    case USMALLINT:
    case UINTEGER:
    case UBIGINT:
    case HUGEINT:
    case UHUGEINT:
    case FLOAT:
    case DOUBLE:
    case DECIMAL:
    case BIGNUM:
    case DATE:
    case TIME:
    case TIME_NS:
    case TIME_TZ:
    case TIMESTAMP_SEC:
    case TIMESTAMP_MS:
    case TIMESTAMP:
    case TIMESTAMP_NS:
    case TIMESTAMP_TZ:
    case TIMESTAMP_TZ_NS:
    case INTERVAL:
    case VARCHAR:
    case CHAR:
    case BLOB:
    case GEOMETRY:
    case GEOGRAPHY:
    case UUID:
    case BIT:
    case ENUM:
    case LIST:
    case ARRAY:
    case TUPLE:
    case STRUCT:
    case MAP:
    case VARIANT:
    case UNION:
      return true;
    default:
      return false;
  }
}

[[noreturn]] void ThrowUnsupported(std::string_view label,
                                   const duckdb::LogicalType& type,
                                   std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                  ERR_MSG("Column '", label, "' has unsupported type ",
                          type.ToString(), " and can not be ", what));
}

void RequireTermDictionary(std::string_view label,
                           const duckdb::LogicalType& type,
                           const catalog::Object* dictionary) {
  if (dictionary) {
    CheckTakesDictionary(label, type, dictionary->header.name);
  }
  if (irs::pg::IsInetOrCidr(type)) {
    return;
  }
  if (!HasTermDictionary(type)) {
    ThrowUnsupported(label, type, "indexed");
  }
}

void RequireTokenizable(std::string_view label,
                        const duckdb::LogicalType& type) {
  const auto element = irs::analysis::ElementType(type).id();
  if (element != duckdb::LogicalTypeId::VARCHAR &&
      element != duckdb::LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("Column '", label,
              "' uses a tokenizer; must be VARCHAR, BLOB, or a LIST/ARRAY of "
              "VARCHAR/BLOB (got ",
              type.ToString(), ")"));
  }
}

duckdb::LogicalType TokenizedType(const duckdb::LogicalType& type) {
  const auto& element = irs::analysis::ElementType(type);
  return element.IsJSONType() ? duckdb::LogicalType::VARCHAR : element;
}

PkColumnKind RowKeyOf(const catalog::Options& options,
                      const std::optional<duckdb::LogicalType>& key,
                      bool of_table) {
  const auto written = [&] -> std::string {
    const auto it = options.find(kStorePkOption);
    if (it == options.end()) {
      return "auto";
    }
    auto text = absl::AsciiStrToLower(it->second.ToString());
    return text == "true" ? "auto" : text == "false" ? "none" : text;
  }();
  const auto refuse = [&](std::string_view needed, std::string_view has) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("store_pk = '", written, "' requires a ", needed,
                            " key; this index's key is ", has));
  };
  const bool file_row = key && *key == FileIndexRowNumberStructType();
  if (written == "none") {
    return PkColumnKind::None;
  }
  if (written == "auto") {
    return key ? PkColumnKind::Has : PkColumnKind::Unable;
  }
  if (written == "i64") {
    if (!key || key->id() == duckdb::LogicalTypeId::STRUCT) {
      refuse("single-part row", !key       ? "synthetic"
                                : file_row ? "(file_index, row)"
                                           : "a user key_columns struct");
    }
    return PkColumnKind::Has;
  }
  if (written == "i64i64") {
    if (!file_row) {
      refuse("two-part (file_index, row)",
             of_table ? "the table rowid" : "single-part");
    }
    return PkColumnKind::Has;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("store_pk must be one of none/auto/i64/i64i64 (or "
                          "true/false), got '",
                          written, "'"));
}

std::vector<ColumnId> NumbersOfColumns(const catalog::Object& relation) {
  std::vector<ColumnId> numbers;
  if (const auto* view = relation.If<catalog::ViewDefinition>()) {
    numbers.resize(view->columns.size());
    absl::c_iota(numbers, ColumnId{0});
    return numbers;
  }
  const auto& table = relation.As<TableDefinition>();
  numbers.reserve(table.columns.size());
  for (const auto& column : RowColumns(table)) {
    numbers.push_back(column.storage);
  }
  return numbers;
}

class FormBuilder final {
 public:
  FormBuilder(const catalog::Change& change, const catalog::Object& relation,
              const catalog::IndexDefinition& index)
    : _change{change},
      _context{change.Context()},
      _relation{relation},
      _index{index},
      _table{relation.If<TableDefinition>()},
      _columns{NumbersOfColumns(relation)} {}

  search::IndexForm Build() && {
    _form.keys.reserve(_index.keys.size() + _index.included.size());
    for (const auto& key : _index.keys) {
      AddKey(key);
    }
    for (const auto& included : _index.included) {
      AddIncluded(included);
    }
    for (const auto& shapes : _shapes) {
      RequireStored(shapes);
    }
    if (_index.unique) {
      SetUnique();
    }
    if (_index.predicate) {
      SetPredicate();
    }
    if (const auto* view = _relation.If<catalog::ViewDefinition>()) {
      _form.query_number = view->query_number;
    }
    _form.pk = RowKeyOf(_index.options, KeyOfRows(), _table);
    if (const auto it = _index.options.find(search::kOptimizeTopKOption);
        it != _index.options.end() && !it->second.IsNull()) {
      _form.top_k_scorer =
        search::ParseScorerExpression(&_context, it->second.ToString());
    }
    return std::move(_form);
  }

 private:
  struct Value {
    std::string label;
    duckdb::LogicalType type;
    ColumnId column = kInvalidColumnId;
    std::unique_ptr<duckdb::Expression> expression;
  };

  struct Added {
    void RefuseTwice(std::string_view what, std::string_view hint) const {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(bare ? "Column" : "Expression", " '", label,
                "' is listed more than once with a ", what, " per indexed ",
                bare ? "column" : "expression", ". ", hint));
    }

    std::string label;
    duckdb::LogicalType type;
    search::FormField& field;
    irs::field_id number = irs::field_limits::invalid();
    irs::field_id column = irs::field_limits::invalid();
    bool bare = false;
  };

  struct Shapes {
    std::string label;
    irs::field_id field;
    bool stands_in_table;
  };

  irs::field_id NewNumber() {
    return _table ? _change.NewOid(catalog::IsSession(_relation.header.oid))
                  : ++_last_number;
  }

  Value ColumnOfView(Oid column) const {
    const auto& columns = _relation.As<catalog::ViewDefinition>().columns;
    const auto own = absl::c_find_if(
      columns, [&](const auto& each) { return each.oid == column; });
    SDB_ASSERT(own != columns.end());
    return {
      .label = own->name,
      .type = own->type,
      .column = static_cast<ColumnId>(own - columns.begin()),
    };
  }

  Value ValueOf(Oid column, const catalog::StoredExpression& expression) const {
    if (_table && column != 0) {
      const auto& own = *ColumnOf(*_table, column);
      if (own.content != catalog::Column::Content::Virtual) {
        return {.label = own.name, .type = own.type, .column = own.storage};
      }
      return {.label = own.name,
              .type = own.type,
              .expression =
                BindOverColumns(_context, _relation, *own.value, own.type)};
    }
    if (column != 0) {
      return ColumnOfView(column);
    }
    auto bound = BindOverColumns(_context, _relation, *expression);
    return {.label = expression->ToString(),
            .type = bound->GetReturnType(),
            .expression = std::move(bound)};
  }

  Added Add(Oid column, const catalog::StoredExpression& expression) {
    auto value = ValueOf(column, expression);
    const auto block =
      kFirstIndexFieldId + _form.keys.size() * kNumbersOfExpression;
    _last_number = block;
    auto& key = _form.keys.emplace_back();
    key.column = value.column;
    key.type = value.type;
    if (value.expression) {
      CheckExpression(_context, *value.expression);
      key.expression =
        NormalizedExpression(*value.expression, _columns, _context);
      const auto [it, added] = _expressions.try_emplace(key.expression, block);
      if (added && _table) {
        it->second = NewNumber();
      }
      key.field = it->second;
    } else {
      const auto [it, added] = _fields.try_emplace(key.column, key.column);
      if (added && _table) {
        it->second = NewNumber();
      }
      key.field = it->second;
    }
    return {
      .label = std::move(value.label),
      .type = std::move(value.type),
      .field = _form.fields[key.field],
      .number = key.field,
      .column = key.column,
      .bare = !value.expression,
    };
  }

  void AddKey(const catalog::IndexKey& key) {
    const auto added = Add(key.column, key.expression);
    auto& field = added.field;
    if (IsVectorMethod(key.method)) {
      const auto options = ReadVectorOptions(_context, key.method, added.label,
                                             added.type, key.options);
      if (field.column_options.ann_info) {
        added.RefuseTwice(
          "vector opclass; the catalog stores a single vector index",
          "Remove the duplicate.");
      }
      auto& ann = field.column_options.ann_info;
      ann = options.ann_info;
      ann->index_id = added.number;
      ann->column_id = added.bare ? added.column : added.number;
      if (_index.form) {
        const auto& before = *_index.form;
        const auto& known =
          before.fields.at(before.keys[_form.keys.size() - 1].field);
        ann->sample_factor = known.column_options.ann_info->sample_factor;
        ann->posting_size = known.column_options.ann_info->posting_size;
      }
      field.column_options.compression = options.compression;
      field.store_values = true;
      return;
    }
    if (key.method == catalog::kPlainKeyMethod) {
      field.store_values = true;
      return;
    }
    if (IsGeo(key, added.type)) {
      AddGeo(added, key.options);
      return;
    }
    const auto* dictionary =
      key.dictionary != 0 ? &_change.View().Get(key.dictionary) : nullptr;
    RequireTermDictionary(added.label, added.type, dictionary);
    if (field.term_dictionary && (dictionary || field.HasTextDictionary())) {
      added.RefuseTwice(
        "tokenizer opclass; the catalog stores a single tokenizer",
        absl::StrCat("Stack `included(...)` on the same ",
                     added.bare ? "column" : "expression",
                     " instead, or remove the duplicate."));
    }
    field.term_dictionary = true;
    if (dictionary) {
      SetDictionary(added, *dictionary);
    }
  }

  void AddGeo(const Added& added, const catalog::Options& options) {
    const auto geo = ReadGeoOptions(added.label, added.type, options);
    auto& field = added.field;
    if (field.term_dictionary) {
      added.RefuseTwice("geo opclass", "Remove the duplicate.");
    }
    field.geo = geo;
    field.term_dictionary = true;
    _shapes.emplace_back(added.label, added.number,
                         _table && irs::field_limits::valid(added.column));
  }

  void RequireStored(const Shapes& shapes) const {
    if (shapes.stands_in_table || _form.fields.at(shapes.field).store_values) {
      return;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("a geo index checks the rows it finds against stored shapes, and "
              "the shapes of '",
              shapes.label, "' are not stored"),
      ERR_HINT("Add (", shapes.label, ") ", catalog::kIncludedKeyMethod,
               "() beside it, which stores them in the index, or index a "
               "column of a table that stores them."));
  }

  void SetDictionary(const Added& added, const catalog::Object& dictionary) {
    RequireTokenizable(added.label, added.type);
    std::shared_ptr<irs::analysis::TokenizerPool> pool;
    try {
      pool = pg::PoolOf(_context, dictionary, TokenizedType(added.type));
    } catch (const std::exception& e) {
      irs::pg::ThrowWithContext(absl::StrCat("Column '", added.label, "'"), e);
    }
    SetTokenizer(
      added.field, irs::analysis::Clone(pool->Config()),
      pg::FeaturesOf(dictionary.As<catalog::DictionaryDefinition>()));
  }

  void SetTokenizer(search::FormField& field,
                    irs::analysis::BoundTokenizerOptions bound,
                    search::Features features) {
    const auto traits = irs::analysis::TraitsOf(bound);
    field.features = features;
    field.is_keyword = traits.keyword;
    if ((traits.store ||
         field.features.HasFeatures(irs::IndexFeatures::Norm)) &&
        !irs::field_limits::valid(field.synthetic_column)) {
      field.synthetic_column = NewNumber();
    }
    field.tokenizer =
      std::make_shared<irs::analysis::BoundTokenizerOptions>(std::move(bound));
  }

  void AddIncluded(const catalog::IncludedColumn& included) {
    const auto added = Add(included.column, included.expression);
    if (!CanBeStored(added.type)) {
      ThrowUnsupported(added.label, added.type, "stored in an inverted index");
    }
    auto& options = added.field.column_options;
    options.compression = included.compression;
    options.compression_level = included.compression_level;
    options.distinct = included.distinct;
    added.field.store_values = true;
  }

  void SetUnique() {
    auto& unique = _form.unique.emplace(search::UniqueForm{
      .field = NewNumber(),
    });
    const auto keys = std::span{_form.keys}.first(_index.keys.size());
    unique.columns.reserve(keys.size());
    for (const auto& key : keys) {
      unique.columns.push_back(key.column);
    }
    if (absl::c_any_of(keys, [](const search::FormKey& key) {
          return !key.expression.empty();
        })) {
      unique.expressions.reserve(keys.size());
      for (const auto& key : keys) {
        unique.expressions.push_back(key.expression);
      }
    }
  }

  void SetPredicate() {
    auto predicate = BindOverColumns(_context, _relation, *_index.predicate);
    if (const auto& type = predicate->GetReturnType();
        type.id() != duckdb::LogicalTypeId::BOOLEAN &&
        type.id() != duckdb::LogicalTypeId::SQLNULL) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("argument of WHERE must be type boolean, not type ",
                catalog::TypeName(catalog::SessionLookup(_context), type)));
    }
    if (!_form.unique) {
      return;
    }
    if (ReadsCatalog(*predicate)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG("the predicate of a unique index cannot convert to or from "
                "reg* types: the conversion reads the catalog"));
    }
    EvaluateConstants(_context, *predicate);
    auto& unique = *_form.unique;
    duckdb::ExpressionIterator::VisitExpression<
      duckdb::BoundColumnRefExpression>(
      *predicate, [&](const duckdb::BoundColumnRefExpression& reference) {
        const auto column =
          _columns[reference.Binding().column_index.GetIndex()];
        if (!absl::c_linear_search(unique.predicate_columns, column)) {
          unique.predicate_columns.push_back(column);
        }
      });
    unique.predicate =
      NormalizedConjuncts(std::move(predicate), _columns, _context);
  }

  std::optional<duckdb::LogicalType> KeyOfRows() {
    if (_table) {
      return duckdb::LogicalType::ROW_TYPE;
    }
    const auto source = ResolveViewFastPath(
      _context, _relation.As<catalog::ViewDefinition>(), _index.options);
    if (!source) {
      return std::nullopt;
    }
    _form.remote_key = source->remote_key;
    SDB_IF_FAILURE("index_without_remote_key") {
      _form.remote_key = duckdb::LogicalType{};
    }
    return source->GeneratedPkType();
  }

  const catalog::Change& _change;
  duckdb::ClientContext& _context;
  const catalog::Object& _relation;
  const catalog::IndexDefinition& _index;
  const TableDefinition* _table;
  std::vector<ColumnId> _columns;
  search::IndexForm _form;
  std::vector<Shapes> _shapes;
  irs::containers::FlatHashMap<std::string, irs::field_id> _expressions;
  irs::containers::FlatHashMap<ColumnId, irs::field_id> _fields;
  irs::field_id _last_number = 0;
};

}  // namespace

void CheckTakesDictionary(std::string_view label,
                          const duckdb::LogicalType& type,
                          std::string_view dictionary) {
  if (irs::pg::IsInetOrCidr(type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("Column '", label, "' has type ", type.ToString(),
              " and can not use the text search dictionary '", dictionary, "'"),
      ERR_HINT("Index an ", type.ToString(), " column without an opclass: (",
               label, ")"));
  }
}

bool HasTermDictionary(const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::LIST ||
      type.id() == duckdb::LogicalTypeId::ARRAY) {
    const auto child = irs::analysis::ElementType(type);
    return !duckdb::GeoType::IsGeo(child) && term_dict::IsIndexable(child.id());
  }
  return term_dict::IsIndexable(type);
}

std::unique_ptr<duckdb::Expression> BindOverColumns(
  duckdb::ClientContext& context, const catalog::Object& relation,
  const duckdb::ParsedExpression& expression, const duckdb::LogicalType& type) {
  return OverColumns(duckdb::RowBinder::BindUnchecked(
    context, relation, expression, type, duckdb::RowBinder::kIndex));
}

std::shared_ptr<const search::IndexForm> WithLabelsOf(
  duckdb::ClientContext& context, const search::IndexForm& form,
  const duckdb::LogicalType& type) {
  auto after = std::make_shared<search::IndexForm>(form);
  bool holds = false;
  const auto follow = [&](std::string& expression) {
    if (expression.empty()) {
      return;
    }
    auto now = WithCurrentLabels(expression, context);
    holds |= now != expression;
    expression = std::move(now);
  };
  for (auto& key : after->keys) {
    if (catalog::HoldsType(key.type, type.Oid())) {
      key.type = catalog::Retyped(key.type, type);
      holds = true;
    }
    follow(key.expression);
  }
  if (auto& unique = after->unique) {
    absl::c_for_each(unique->expressions, follow);
    absl::c_for_each(unique->predicate, follow);
  }
  return holds ? std::move(after) : nullptr;
}

std::shared_ptr<const search::IndexForm> MakeIndexForm(
  const catalog::Change& change, const catalog::Object& relation,
  const catalog::IndexDefinition& index) {
  return std::make_shared<const search::IndexForm>(
    FormBuilder{change, relation, index}.Build());
}

}  // namespace sdb::connector
