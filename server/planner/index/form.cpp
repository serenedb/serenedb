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
#include <variant>

#include "iresearch/analysis/token_type.hpp"
#include "iresearch/analysis/tokenizers/geo.hpp"
#include "iresearch/runtime/settings.hpp"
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
#include "server/optimizer/search/geo_validate.hpp"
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
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/index_terms.hpp"
#include "server/storage/store_options.hpp"

namespace sdb::connector {
namespace {

using catalog::Oid;
using catalog::TableDefinition;
using search::PkColumnKind;

constexpr std::string_view kStorePkOption = "store_pk";
constexpr irs::field_id kNumbersOfExpression = 8;

bool IsGeo(const irs::analysis::TokenizerOptions& options) {
  return std::holds_alternative<irs::analysis::GeoPointTokenizer::Options>(
           options.config) ||
         std::holds_alternative<irs::analysis::GeoJsonTokenizer::Options>(
           options.config);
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
  if (!HasTermDictionary(type) &&
      (type.id() != duckdb::LogicalTypeId::GEOMETRY || !dictionary)) {
    ThrowUnsupported(label, type, "indexed");
  }
}

void RequireTokenizable(std::string_view label, const duckdb::LogicalType& type,
                        const irs::analysis::TokenizerOptions& options) {
  if (IsGeo(options)) {
    if (type.id() == duckdb::LogicalTypeId::GEOMETRY) {
      ValidateGeometryCRS84(type, absl::StrCat("Column '", label, "'"));
    } else if (!type.IsJSONType()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("Column '", label,
                "' uses a geo analyzer; must be JSON (GeoJSON) or GEOMETRY"));
    }
    return;
  }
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

struct KeyValue {
  std::string label;
  duckdb::LogicalType type;
  ColumnId column = kInvalidColumnId;
  std::unique_ptr<duckdb::Expression> expression;
};

KeyValue ColumnOfView(const catalog::ViewDefinition& view, Oid column) {
  const auto own = absl::c_find_if(
    view.columns, [&](const auto& each) { return each.oid == column; });
  SDB_ASSERT(own != view.columns.end());
  return {
    .label = own->name,
    .type = own->type,
    .column = static_cast<ColumnId>(own - view.columns.begin()),
  };
}

KeyValue ValueOf(duckdb::ClientContext& context,
                 const catalog::Object& relation, Oid column,
                 const catalog::StoredExpression& expression) {
  const auto* table = relation.If<TableDefinition>();
  if (table && column != 0) {
    const auto& own = *ColumnOf(*table, column);
    if (own.content != catalog::Column::Content::Virtual) {
      return {.label = own.name, .type = own.type, .column = own.storage};
    }
    return {
      .label = own.name,
      .type = own.type,
      .expression = BindOverColumns(context, relation, *own.value, own.type),
    };
  }
  if (column != 0) {
    return ColumnOfView(relation.As<catalog::ViewDefinition>(), column);
  }
  auto bound = BindOverColumns(context, relation, *expression);
  return {
    .label = expression->ToString(),
    .type = bound->GetReturnType(),
    .expression = std::move(bound),
  };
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
    _form.default_collation =
      _index.form
        ? _index.form->default_collation
        : duckdb::Settings::Get<duckdb::DefaultCollationSetting>(_context);
    if (const auto it = _index.options.find(search::kOptimizeTopKOption);
        it != _index.options.end() && !it->second.IsNull()) {
      _form.top_k_scorer =
        search::ParseScorerExpression(&_context, it->second.ToString());
    }
    return std::move(_form);
  }

 private:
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

  irs::field_id NewNumber() {
    return _table ? _change.NewOid(catalog::IsSession(_relation.header.oid))
                  : ++_last_number;
  }

  Added Add(Oid column, const catalog::StoredExpression& expression) {
    auto value = ValueOf(_context, _relation, column, expression);
    const auto block =
      kFirstIndexFieldId + _form.keys.size() * kNumbersOfExpression;
    _last_number = block;
    auto& key = _form.keys.emplace_back();
    key.column = value.column;
    key.type = value.type;
    if (value.expression) {
      CheckExpression(_context, *value.expression);
      const auto [it, added] = _expressions.try_emplace(
        NormalizedExpression(*value.expression, _columns, _context), block);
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

  void SetDictionary(const Added& added, const catalog::Object& dictionary) {
    RequireTokenizable(added.label, added.type,
                       pg::OptionsOf(_context, dictionary));
    std::shared_ptr<irs::analysis::TokenizerPool> pool;
    try {
      pool = pg::PoolOf(_context, dictionary, TokenizedType(added.type));
    } catch (const std::exception& e) {
      irs::pg::ThrowWithContext(absl::StrCat("Column '", added.label, "'"), e);
    }
    const auto& bound = pool->Config();
    const auto traits = irs::analysis::TraitsOf(bound);
    auto& field = added.field;
    field.tokenizer = std::make_shared<irs::analysis::BoundTokenizerOptions>(
      irs::analysis::Clone(bound));
    field.features =
      pg::FeaturesOf(dictionary.As<catalog::DictionaryDefinition>());
    field.is_keyword = traits.keyword;
    field.whole_value = IsGeo(bound);
    if ((traits.store ||
         field.features.HasFeatures(irs::IndexFeatures::Norm)) &&
        !irs::field_limits::valid(field.synthetic_column)) {
      field.synthetic_column = NewNumber();
    }
    if (field.whole_value && !traits.store) {
      field.store_values = true;
    }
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
    const auto child = irs::analysis::ElementType(type).id();
    return child != duckdb::LogicalTypeId::GEOMETRY &&
           term_dict::IsIndexable(child);
  }
  return type.id() != duckdb::LogicalTypeId::GEOMETRY &&
         term_dict::IsIndexable(type);
}

std::unique_ptr<duckdb::Expression> BindOverColumns(
  duckdb::ClientContext& context, const catalog::Object& relation,
  const duckdb::ParsedExpression& expression, const duckdb::LogicalType& type) {
  return OverColumns(duckdb::RowBinder::BindUnchecked(
    context, relation, expression, type, duckdb::RowBinder::kIndex));
}

search::BoundKeys BindKeys(duckdb::ClientContext& context,
                           const catalog::Object& relation,
                           const catalog::IndexDefinition& index) {
  const auto columns = NumbersOfColumns(relation);
  search::BoundKeys keys;
  keys.expressions.reserve(index.keys.size() + index.included.size());
  const auto add = [&](Oid column,
                       const catalog::StoredExpression& expression) {
    const auto value = ValueOf(context, relation, column, expression);
    keys.expressions.push_back(value.expression
                                 ? BindKey(*value.expression, columns, context)
                                 : search::BoundKey{});
  };
  for (const auto& key : index.keys) {
    add(key.column, key.expression);
  }
  for (const auto& included : index.included) {
    add(included.column, included.expression);
  }
  if (index.unique && index.predicate) {
    for (const auto& conjunct : Conjuncts(
           BindOverColumns(context, relation, *index.predicate), context)) {
      keys.predicate.push_back(BindKey(*conjunct, columns, context));
    }
  }
  return keys;
}

std::shared_ptr<const search::IndexForm> WithLabelsOf(
  const search::IndexForm& form, const duckdb::LogicalType& type) {
  const auto holds = [&](const search::FormKey& key) {
    return catalog::HoldsType(key.type, type.Oid());
  };
  if (absl::c_none_of(form.keys, holds)) {
    return nullptr;
  }
  auto after = std::make_shared<search::IndexForm>(form);
  for (auto& key : after->keys) {
    key.type = catalog::Retyped(key.type, type);
  }
  return after;
}

std::shared_ptr<const search::IndexForm> MakeIndexForm(
  const catalog::Change& change, const catalog::Object& relation,
  const catalog::IndexDefinition& index) {
  return std::make_shared<const search::IndexForm>(
    FormBuilder{change, relation, index}.Build());
}

}  // namespace sdb::connector
namespace sdb::search {

const BoundKeys& KeyExpressions::Bound(duckdb::ClientContext& context) const {
  return _bound.Get([&] {
    const auto& index = _index.As<catalog::IndexDefinition>();
    auto& caller = ConnectionContext::Get(context);
    const auto own = std::make_shared<ConnectionContext>(SessionIdentity{});
    own->SetSetting(duckdb::DefaultCollationSetting::Name,
                    duckdb::Value{index.form->default_collation});
    own->replayed = caller.replayed;
    own->checks_domains = false;
    BoundKeys keys;
    own->RunFunctionInTransaction([&] {
      own->Transaction().ReadAs(caller.Transaction());
      keys = connector::BindKeys(*own, _relation, index);
    });
    return keys;
  });
}

}  // namespace sdb::search
