#include "iresearch/planner/table_binding.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/bind_context.hpp"
#include "iresearch/planner/bound_query_node.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_lambdaref_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"

#include "iresearch/common/sql_identifier.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <algorithm>

namespace duckdb {

Binding::Binding(BindingType binding_type, BindingAlias alias_p, std::vector<LogicalType> coltypes,
                 std::vector<Identifier> colnames, TableIndex index, bool case_sensitive)
    : binding_type(binding_type), alias(std::move(alias_p)), index(index), types(std::move(coltypes)),
      name_map(0, IdentifierHashFunction(case_sensitive), IdentifierEquality(case_sensitive)) {
	names.reserve(colnames.size());
	for (auto &colname : colnames) {
		names.emplace_back(std::move(colname));
	}
	Initialize();
}

void Binding::Initialize() {
	D_ASSERT(types.size() == names.size());
	const IdentifierEquality same_name(true);
	std::vector<idx_t> repeated;
	for (idx_t i = 0; i < names.size(); i++) {
		D_ASSERT(!names[i].empty());
		const auto [entry, inserted] = name_map.emplace(names[i], i);
		if (!inserted && (same_name(entry->first, names[i]) || !exact_name_map.emplace(names[i], i).second)) {
			repeated.push_back(i);
		}
	}
	if (repeated.empty()) {
		return;
	}
	display_names = names;
	for (auto i : repeated) {
		for (idx_t n = 1;; n++) {
			Identifier key(absl::StrCat(display_names[i].GetIdentifierName(), ":", n));
			if (name_map.emplace(key, i).second) {
				names[i] = std::move(key);
				break;
			}
		}
	}
}

BindingType Binding::GetBindingType() {
	return binding_type;
}

const BindingAlias &Binding::GetBindingAlias() {
	return alias;
}

TableIndex Binding::GetIndex() {
	return index;
}

const std::vector<LogicalType> &Binding::GetColumnTypes() {
	return types;
}

const std::vector<Identifier> &Binding::GetColumnNames() {
	return names;
}

const std::vector<Identifier> &Binding::GetColumnDisplayNames() {
	return display_names.empty() ? names : display_names;
}

idx_t Binding::GetColumnCount() {
	return GetColumnNames().size();
}

void Binding::SetColumnType(idx_t col_idx, LogicalType type_p) {
	types[col_idx] = std::move(type_p);
}

void Binding::SetNullExtended(LogicalOperator &join) {
	if (!outer_join) {
		outer_join = join;
	}
}

bool Binding::IsNullExtended() const {
	return outer_join;
}

ColumnBinding Binding::GetRowMarker(Binder &binder) {
	if (!row_marker.IsValid()) {
		row_marker = binder.GenerateTableIndex();
		std::vector<std::unique_ptr<Expression>> expressions;
		expressions.push_back(std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
		auto marker = std::make_unique<LogicalProjection>(row_marker, std::move(expressions));
		marker->AddChild(std::make_unique<LogicalDummyScan>(binder.GenerateTableIndex()));
		auto side = absl::c_find_if(outer_join->children, [&](const std::unique_ptr<LogicalOperator> &child) {
			return absl::c_any_of(child->GetColumnBindings(),
			                      [&](const ColumnBinding &column) { return column.table_index == index; });
		});
		D_ASSERT(side != outer_join->children.end());
		*side = LogicalCrossProduct::Create(std::move(*side), std::move(marker));
	}
	return ColumnBinding(row_marker, ProjectionIndex(0));
}

const Identifier &Binding::GetAlias() const {
	return alias.GetAlias();
}

optional_ptr<const std::pair<const Identifier, column_t>> Binding::FindColumn(const Identifier &column_name) const {
	if (!exact_name_map.empty()) {
		auto exact = exact_name_map.find(column_name);
		if (exact != exact_name_map.end()) {
			return &*exact;
		}
	}
	auto entry = name_map.find(column_name);
	return entry == name_map.end() ? nullptr : &*entry;
}

bool Binding::TryGetBindingIndex(const Identifier &column_name, column_t &result) {
	auto entry = FindColumn(column_name);
	if (!entry) {
		return false;
	}
	result = entry->second;
	return true;
}

column_t Binding::GetBindingIndex(const Identifier &column_name) {
	column_t result;
	if (!TryGetBindingIndex(column_name, result)) {
		throw InternalException("Binding index for column %s not found", column_name);
	}
	return result;
}

bool Binding::HasMatchingBinding(const Identifier &column_name) {
	column_t result;
	return TryGetBindingIndex(column_name, result);
}

void Binding::AddColumnAlias(const Identifier &column_alias, column_t column_index) {
	D_ASSERT(column_index < names.size());
	if (name_map.find(column_alias) != name_map.end()) {
		// a column with this name already exists - the alias is not required
		return;
	}
	name_map[column_alias] = column_index;
}

const Identifier &Binding::GetRegisteredColumnName(const Identifier &column_name) {
	auto entry = FindColumn(column_name);
	return entry ? entry->first : column_name;
}

void Binding::SetBoundColumnAlias(ColumnRefExpression &colref) {
	if (!colref.GetAlias().empty()) {
		return;
	}
	colref.SetAlias(GetRegisteredColumnName(colref.GetColumnName()));
}

ErrorData Binding::ColumnNotFoundError(const Identifier &column_name) const {
	return ErrorData(ExceptionType::BINDER,
	                 absl::StrCat("Values list ", SQLQuotedIdentifier::ToString(GetAlias()),
	                              " does not have a column named ", SQLQuotedIdentifier::ToString(column_name)));
}

BindResult Binding::Bind(ColumnRefExpression &colref, idx_t depth) {
	column_t column_index;
	bool success = false;
	success = TryGetBindingIndex(colref.GetColumnName(), column_index);
	if (!success) {
		return BindResult(ColumnNotFoundError(colref.GetColumnName()));
	}
	ColumnBinding binding;
	binding.table_index = index;
	binding.column_index = ProjectionIndex(column_index);
	LogicalType sql_type = types[column_index];
	SetBoundColumnAlias(colref);
	return BindResult(std::make_unique<BoundColumnRefExpression>(Identifier(colref.GetName()), sql_type, binding, depth));
}

optional_ptr<StandardEntry> Binding::GetStandardEntry() {
	return nullptr;
}

BindingAlias Binding::GetAlias(const Identifier &explicit_alias, optional_ptr<StandardEntry> entry) {
	if (!explicit_alias.empty()) {
		return BindingAlias(explicit_alias);
	}
	if (!entry) {
		throw InternalException("Binding::GetAlias called - but neither an alias nor an entry was provided");
	}
	// no explicit alias provided - generate from entry
	return BindingAlias(*entry);
}

EntryBinding::EntryBinding(BindingAlias alias, std::vector<LogicalType> types_p, std::vector<Identifier> names_p,
                           TableIndex index, StandardEntry &entry, bool case_sensitive)
    : Binding(BindingType::CATALOG_ENTRY, std::move(alias), std::move(types_p), std::move(names_p), index,
              case_sensitive),
      entry(entry) {
}

optional_ptr<StandardEntry> EntryBinding::GetStandardEntry() {
	return &entry;
}

TableBinding::TableBinding(BindingAlias alias, std::vector<LogicalType> types_p, std::vector<Identifier> names_p,
                           std::vector<ColumnIndex> &bound_column_ids, optional_ptr<StandardEntry> entry, TableIndex index,
                           virtual_column_map_t virtual_columns_p, std::vector<column_t> row_id_columns_p,
                           bool case_sensitive)
    : Binding(BindingType::TABLE, std::move(alias), std::move(types_p), std::move(names_p), index, case_sensitive),
      bound_column_ids(bound_column_ids), entry(entry), virtual_columns(std::move(virtual_columns_p)),
      row_id_columns(std::move(row_id_columns_p)) {
	for (auto &ventry : virtual_columns) {
		auto idx = ventry.first;
		auto &name = ventry.second.name;
		if (idx < VIRTUAL_COLUMN_START) {
			throw BinderException(
			    "Virtual column index must be larger than VIRTUAL_COLUMN_START - found %d for column %s", idx, name);
		}
		if (idx == COLUMN_IDENTIFIER_EMPTY) {
			// the empty column cannot be queried by the user
			continue;
		}
		if (idx == COLUMN_IDENTIFIER_ROW_NUMBER) {
			// the row_number column cannot be queried by the user
			continue;
		}
		if (name_map.find(name) == name_map.end()) {
			name_map[name] = idx;
		}
	}
}

static void ReplaceAliases(ParsedExpression &root_expr, const ColumnList &list,
                           const irs::containers::NodeHashMap<idx_t, Identifier> &alias_map) {
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(root_expr, [&](ColumnRefExpression &colref) {
		D_ASSERT(!colref.IsQualified());
		auto &col_names = colref.ColumnNamesMutable();
		D_ASSERT(col_names.size() == 1);
		if (col_names[0].StartsWith(ColumnList::SHARED_GENERATED_PREFIX)) {
			return;
		}
		auto idx_entry = list.GetColumnIndex(col_names[0]);
		auto &alias = alias_map.at(idx_entry.index);
		col_names = std::vector<Identifier> {alias};
	});
}

static void BakeTableName(ParsedExpression &root_expr, const BindingAlias &binding_alias) {
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(root_expr, [&](ColumnRefExpression &colref) {
		D_ASSERT(!colref.IsQualified());
		auto &col_names = colref.ColumnNamesMutable();
		if (col_names[0].StartsWith(ColumnList::SHARED_GENERATED_PREFIX)) {
			return;
		}
		col_names.insert(col_names.begin(), binding_alias.GetAlias());
		if (!binding_alias.GetSchema().empty()) {
			col_names.insert(col_names.begin(), binding_alias.GetSchema());
		}
		if (!binding_alias.GetCatalog().empty()) {
			col_names.insert(col_names.begin(), binding_alias.GetCatalog());
		}
	});
}

std::unique_ptr<ParsedExpression> TableBinding::ExpandGeneratedColumn(ClientContext &context,
                                                                 const Identifier &column_name) {
	auto catalog_entry = GetStandardEntry();
	D_ASSERT(catalog_entry); // Should only be called on a TableBinding

	D_ASSERT(catalog_entry->type == CatalogType::TABLE_ENTRY);
	auto &table_entry = catalog_entry->Cast<TableCatalogEntry>();

	// Get the index of the generated column
	auto column_index = GetBindingIndex(column_name);
	D_ASSERT(table_entry.GetColumn(LogicalIndex(column_index)).Generated());
	// Get a copy of the generated column
	auto expression =
	    Binder::QualifiedGeneratedExpression(context, table_entry, table_entry.GetColumn(LogicalIndex(column_index)));
	irs::containers::NodeHashMap<idx_t, Identifier> alias_map;
	for (auto &entry : name_map) {
		alias_map[entry.second] = entry.first;
	}
	ReplaceAliases(*expression, table_entry.GetColumns(), alias_map);
	BakeTableName(*expression, alias);
	return (expression);
}

idx_t TableBinding::FindBoundColumn(column_t column_index) {
	static constexpr idx_t LINEAR_SEARCH_COLUMNS = 64;
	auto &column_ids = bound_column_ids;
	if (column_ids.size() <= LINEAR_SEARCH_COLUMNS) {
		for (idx_t i = 0; i < column_ids.size(); ++i) {
			if (column_ids[i].GetPrimaryIndex() == column_index) {
				return i;
			}
		}
		return column_ids.size();
	}
	if (column_ids.data() != indexed_ids || column_ids.size() < indexed_count) {
		bound_positions.clear();
		indexed_ids = column_ids.data();
		indexed_count = 0;
	}
	for (; indexed_count < column_ids.size(); indexed_count++) {
		bound_positions.emplace(column_ids[indexed_count].GetPrimaryIndex(), indexed_count);
	}
	const auto entry = bound_positions.find(column_index);
	return entry == bound_positions.end() ? column_ids.size() : entry->second;
}

ColumnBinding TableBinding::GetColumnBinding(column_t column_index) {
	auto &column_ids = bound_column_ids;
	ColumnBinding binding;

	// Locate the column_id that matches the 'column_index'
	binding.column_index = ProjectionIndex(FindBoundColumn(column_index));
	// If it wasn't found, add it
	if (binding.column_index == column_ids.size()) {
		column_ids.emplace_back(column_index);
	}

	binding.table_index = index;
	return binding;
}

BindResult TableBinding::Bind(ColumnRefExpression &colref, idx_t depth) {
	auto &column_name = colref.GetColumnName();
	column_t column_index;
	bool success = false;
	success = TryGetBindingIndex(column_name, column_index);
	if (!success) {
		return BindResult(ColumnNotFoundError(column_name));
	}
	auto entry = GetStandardEntry();
	if (entry && !IsVirtualColumn(column_index)) {
		D_ASSERT(entry->type == CatalogType::TABLE_ENTRY);
		// Either there is no table, or the columns category has to be standard
		auto &table_entry = entry->Cast<TableCatalogEntry>();
		auto &column_entry = table_entry.GetColumn(LogicalIndex(column_index));
		(void)table_entry;
		(void)column_entry;
		D_ASSERT(column_entry.Category() != TableColumnType::GENERATED_VIRTUAL);
	}
	// fetch the type of the column
	LogicalType col_type;
	auto ventry = virtual_columns.find(column_index);
	if (ventry != virtual_columns.end()) {
		if (column_index == COLUMN_IDENTIFIER_TABLE_OID && entry) {
			auto oid = std::make_unique<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(entry->oid)));
			oid->SetAlias(Identifier(colref.GetName()));
			return BindResult(std::move(oid));
		}
		if (column_index == COLUMN_IDENTIFIER_XMIN || column_index == COLUMN_IDENTIFIER_XMAX ||
		    column_index == COLUMN_IDENTIFIER_CMIN || column_index == COLUMN_IDENTIFIER_CMAX) {
			auto result =
			    BoundCastExpression::Create(std::make_unique<BoundConstantExpression>(Value::BIGINT(0)), ventry->second.type,
			                                BoundCastInfo(DefaultCasts::ReinterpretCast));
			result->SetAlias(Identifier(colref.GetName()));
			return BindResult(std::move(result));
		}
		if (column_index == COLUMN_IDENTIFIER_CTID) {
			auto row_id_ref = std::make_unique<BoundColumnRefExpression>(Identifier(colref.GetName()), LogicalType::ROW_TYPE,
			                                                      GetColumnBinding(RowIdColumn().GetIndex()), depth);
			auto result = BoundCastExpression::Create(std::move(row_id_ref), ventry->second.type,
			                                          BoundCastInfo(DefaultCasts::ReinterpretCast));
			result->SetAlias(Identifier(colref.GetName()));
			return BindResult(std::move(result));
		}
		// virtual column - fetch type from there
		col_type = ventry->second.type;
	} else {
		// normal column: fetch type from base column
		col_type = types[column_index];
		SetBoundColumnAlias(colref);
	}
	ColumnBinding binding = GetColumnBinding(column_index);
	return BindResult(std::make_unique<BoundColumnRefExpression>(Identifier(colref.GetName()), col_type, binding, depth));
}

optional_ptr<StandardEntry> TableBinding::GetStandardEntry() {
	return entry;
}

optional_idx TableBinding::RowIdColumn() const {
	if (!row_id_columns.empty()) {
		return row_id_columns[0];
	}
	if (entry && entry->type == CatalogType::TABLE_ENTRY) {
		return entry->Cast<TableCatalogEntry>().GetRowIdColumns()[0];
	}
	if (virtual_columns.find(COLUMN_IDENTIFIER_ROW_ID) != virtual_columns.end()) {
		return COLUMN_IDENTIFIER_ROW_ID;
	}
	return optional_idx();
}

ErrorData TableBinding::ColumnNotFoundError(const Identifier &column_name) const {
	auto candidate_message = StringUtil::CandidatesErrorMessage(IdentifiersToStrings(names),
	                                                            column_name.GetIdentifierName(), "Candidate bindings");
	return ErrorData(ExceptionType::BINDER,
	                 absl::StrCat("Table ", SQLQuotedIdentifier::ToString(alias.GetAlias()),
	                              " does not have a column named ", SQLQuotedIdentifier::ToString(column_name),
	                              candidate_message));
}

DummyBinding::DummyBinding(std::vector<LogicalType> types, std::vector<Identifier> names, std::string dummy_name)
    : Binding(BindingType::DUMMY, BindingAlias(Identifier(absl::StrCat(DummyBinding::DUMMY_NAME, dummy_name))),
              std::move(types), std::move(names), TableIndex()),
      dummy_name(std::move(dummy_name)) {
}

BindResult DummyBinding::Bind(ColumnRefExpression &colref, idx_t depth) {
	column_t column_index;
	if (!TryGetBindingIndex(colref.GetColumnName(), column_index)) {
		throw InternalException("Column %s not found in bindings", colref.GetColumnName());
	}
	ColumnBinding binding(index, ProjectionIndex(column_index));

	// we are binding a parameter to create the dummy binding, no arguments are supplied
	return BindResult(
	    std::make_unique<BoundColumnRefExpression>(Identifier(colref.GetName()), types[column_index], binding, depth));
}

BindResult DummyBinding::Bind(LambdaRefExpression &lambdaref, idx_t depth) {
	column_t column_index;
	if (!TryGetBindingIndex(Identifier(lambdaref.GetName()), column_index)) {
		throw InternalException("Column %s not found in bindings", lambdaref.GetName());
	}
	ColumnBinding binding(index, ProjectionIndex(column_index));
	return BindResult(std::make_unique<BoundLambdaRefExpression>(lambdaref.GetName(), types[column_index], binding,
	                                                      lambdaref.LambdaIndex(), depth));
}

std::unique_ptr<ParsedExpression> DummyBinding::ParamToArg(ColumnRefExpression &colref) {
	column_t column_index;
	if (!TryGetBindingIndex(colref.GetColumnName(), column_index)) {
		throw InternalException("Column %s not found in macro", colref.GetColumnName());
	}
	auto arg = (*arguments)[column_index]->Copy();
	arg->SetAlias(colref.GetAlias());
	arg->SetNamedParameter(colref.IsNamedParameter());
	return arg;
}

CTEBinding::CTEBinding(BindingAlias alias, std::vector<LogicalType> types, std::vector<Identifier> names, TableIndex index,
                       CTEType cte_type, bool case_sensitive)
    : Binding(BindingType::CTE, std::move(alias), std::move(types), std::move(names), index, case_sensitive),
      cte_type(cte_type), reference_count(0) {
}

CTEBinding::CTEBinding(BindingAlias alias_p, std::shared_ptr<CTEBindState> bind_state_p, TableIndex index,
                       bool case_sensitive)
    : Binding(BindingType::CTE, std::move(alias_p), std::vector<LogicalType>(), std::vector<Identifier>(), index,
              case_sensitive),
      cte_type(CTEType::CAN_BE_REFERENCED), reference_count(0), bind_state(std::move(bind_state_p)) {
}

bool CTEBinding::CanBeReferenced() const {
	return cte_type == CTEType::CAN_BE_REFERENCED;
}

bool CTEBinding::IsReferenced() const {
	return reference_count > 0;
}

void CTEBinding::Reference() {
	if (!CanBeReferenced()) {
		throw InternalException("CTE cannot be referenced!");
	}
	if (bind_state) {
		// we have not bound the CTE yet - bind it
		bind_state->Bind(*this);

		// copy over the names / types and initialize the binding
		this->names = bind_state->names;
		this->types = bind_state->types;
		Initialize();

		// finalize binding
		bind_state.reset();
	}
	reference_count++;
}

} // namespace duckdb
