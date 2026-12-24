#include "iresearch/planner/statement_preprocessor.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/database_renamer.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/catalog/catalog_entry/pragma_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_data/alter_domain_info.hpp"
#include "iresearch/parser/parsed_data/alter_sequence_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/statement/copy_database_statement.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/import_statement.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/execution/operator/persistent/physical_export.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/statement/multi_statement.hpp"
#include "iresearch/parser/parsed_data/bound_pragma_info.hpp"
#include "iresearch/function/function.hpp"

#include "iresearch/main/client_context.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/parser/statement/transaction_statement.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/common/enums/current_transaction_state.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static Parser RenderedSQLParser(ClientContext &context) {
	auto options = ParserOptions::Builtin();
	options.grammar = CompiledGrammar::Get(context);
	return Parser(options);
}

enum class PreprocessingTransactionHandling : uint8_t {
	// Not in a transaction and should wrap in an implicit BEGIN/COMMIT
	WRAP_IN_TRANSACTION,
	// Already in an active transaction — set invalidation policy for multi-statement bodies
	SET_INVALIDATION_POLICY,
	// No transaction handling needed (single statement, or no transaction context applies)
	NONE
};

void AddStatements(std::vector<std::unique_ptr<SQLStatement>> &body_statements,
                   const PreprocessingTransactionHandling transaction_handling,
                   std::vector<std::unique_ptr<SQLStatement>> &result_statements) {
	if (transaction_handling == PreprocessingTransactionHandling::WRAP_IN_TRANSACTION) {
		auto begin_info = std::make_unique<TransactionInfo>(
		    TransactionType::BEGIN_TRANSACTION, TransactionInvalidationPolicy::ALL_ERRORS_INVALIDATE_TRANSACTION, true);
		auto begin_stmt = std::make_unique<TransactionStatement>(std::move(begin_info));
		begin_stmt->query = begin_stmt->ToString();
		result_statements.push_back(std::move(begin_stmt));
	} else if (transaction_handling == PreprocessingTransactionHandling::SET_INVALIDATION_POLICY) {
		// Here we do a `SET current_transaction_invalidation_policy='ALL_ERRORS_INVALIDATE_TRANSACTION';`, for the
		// current transaction, to make sure multistatements/pragmas are fully transactional, and invalidate even with
		// minor errors such as binder, parser, etc.
		auto set_stmt = std::make_unique<SetVariableStatement>("current_transaction_invalidation_policy",
		                                                ConstantExpression::String("ALL_ERRORS_INVALIDATE_TRANSACTION"),
		                                                SetScope::GLOBAL);
		set_stmt->query = set_stmt->ToString();
		result_statements.push_back(std::move(set_stmt));
	}

	// insert body_statements into result_statements
	result_statements.insert(result_statements.end(), std::make_move_iterator(body_statements.begin()),
	                         std::make_move_iterator(body_statements.end()));

	if (transaction_handling == PreprocessingTransactionHandling::WRAP_IN_TRANSACTION) {
		auto commit_info = std::make_unique<TransactionInfo>(
		    TransactionType::COMMIT, TransactionInvalidationPolicy::ALL_ERRORS_INVALIDATE_TRANSACTION, true);
		auto commit_stmt = std::make_unique<TransactionStatement>(std::move(commit_info));
		commit_stmt->query = commit_stmt->ToString();
		result_statements.push_back(std::move(commit_stmt));
	} else if (transaction_handling == PreprocessingTransactionHandling::SET_INVALIDATION_POLICY) {
		auto set_stmt = std::make_unique<SetVariableStatement>(
		    "current_transaction_invalidation_policy", ConstantExpression::String("STANDARD_POLICY"), SetScope::GLOBAL);
		set_stmt->query = set_stmt->ToString();
		result_statements.push_back(std::move(set_stmt));
	}
}

StatementPreprocessor::StatementPreprocessor(ClientContext &context) : context(context) {
}

PreprocessingTransactionHandling GetTransactionHandling(std::vector<std::unique_ptr<SQLStatement>> &body_statements,
                                                        CurrentTransactionState full_transaction_state,
                                                        bool skip_handling = false) {
	if (body_statements.size() <= 1 || skip_handling) {
		return PreprocessingTransactionHandling::NONE;
	}
	if (full_transaction_state == NOT_IN_ACTIVE_TRANSACTION) {
		return PreprocessingTransactionHandling::WRAP_IN_TRANSACTION;
	}
	if (full_transaction_state == IN_ACTIVE_TRANSACTION) {
		return PreprocessingTransactionHandling::SET_INVALIDATION_POLICY;
	}
	return PreprocessingTransactionHandling::NONE;
}

void UnpackMultiStatement(MultiStatement &multi_statement, const CurrentTransactionState current_transaction_state,
                          std::vector<std::unique_ptr<SQLStatement>> &new_statements, bool wrap_multi) {
#ifdef DEBUG // MultiStatement should not contain transaction statements
	for (auto &sub_statement : multi_statement.statements) {
		D_ASSERT(sub_statement->type != StatementType::TRANSACTION_STATEMENT);
	}
#endif
	bool has_select = false;
	for (auto &stmt : multi_statement.statements) {
		if (stmt->type == StatementType::SELECT_STATEMENT) {
			// Pivot statements have select, and we don't want to wrap those in transactions.
			has_select = true;
		}
	}
	// !wrap_multi: the caller owns the transaction (pg-wire extended Parse), so emit the bare body.
	auto handling =
	    GetTransactionHandling(multi_statement.statements, current_transaction_state, has_select || !wrap_multi);
	AddStatements(multi_statement.statements, handling, new_statements);
}

static std::unique_ptr<TableRef> TruncateTargetRef(ClientContext &context, TableCatalogEntry &table) {
	auto ref = std::make_unique<BaseTableRef>();
	auto &catalog = table.ParentCatalog();
	ref->SetQualifiedName(QualifiedName::FromCatalogSchema(
	    catalog.GetName(), table.ParentSchemaPath(catalog.GetCatalogTransaction(context)), table.name));
	return std::move(ref);
}

void StatementPreprocessor::ExpandTruncate(MultiStatement &multi_statement) const {
	bool cascade = false;
	bool restart_identity = false;
	for (auto &statement : multi_statement.statements) {
		if (statement->type != StatementType::DELETE_STATEMENT) {
			return;
		}
		auto &node = *statement->Cast<DeleteStatement>().node;
		if (!node.is_truncate) {
			return;
		}
		cascade = cascade || node.truncate_cascade;
		restart_identity = restart_identity || node.truncate_restart_identity;
	}
	if (!cascade && !restart_identity) {
		return;
	}
	std::vector<std::reference_wrapper<TableCatalogEntry>> group;
	auto add = [&](TableCatalogEntry &table) {
		for (auto &member : group) {
			if (member.get().oid == table.oid) {
				return;
			}
		}
		group.push_back(table);
	};
	CatalogEntryRetriever retriever(context);
	for (auto &statement : multi_statement.statements) {
		auto &node = *statement->Cast<DeleteStatement>().node;
		add(retriever.GetEntry<TableCatalogEntry>(
		    AclMode::NoRights, Binder::BindTableName(retriever, node.table->Cast<BaseTableRef>().GetQualifiedName())));
	}
	const auto named = group.size();
	for (idx_t i = 0; cascade && i < group.size(); i++) {
		for (auto &referencing : group[i].get().ReferencingTables(context)) {
			if (!retriever.Shows(referencing.get())) {
				throw PermissionException("permission denied for another table that references \"%s\"",
				                          group[i].get().name.GetIdentifierName());
			}
			add(referencing.get());
		}
	}
	auto &first = multi_statement.statements[0]->Cast<DeleteStatement>();
	const auto query = first.query;
	for (idx_t i = named; i < group.size(); i++) {
		auto statement = std::make_unique<DeleteStatement>();
		statement->node = irs::utils::downCast<DeleteQueryNode>(first.node->Copy());
		statement->node->table = TruncateTargetRef(context, group[i].get());
		statement->query = query;
		multi_statement.statements.push_back(std::move(statement));
	}
	for (auto &statement : multi_statement.statements) {
		auto &node = *statement->Cast<DeleteStatement>().node;
		node.truncate_group.clear();
		for (auto &member : group) {
			node.truncate_group.push_back(TruncateTargetRef(context, member.get()));
		}
	}
	if (!restart_identity) {
		return;
	}
	std::vector<std::unique_ptr<SQLStatement>> restarts;
	for (auto &member : group) {
		for (auto &sequence : Binder::TruncateIdentitySequences(context, member.get())) {
			auto statement = std::make_unique<AlterStatement>();
			statement->info = std::make_unique<RestartSequenceInfo>(
			    AlterEntryData(std::move(sequence), OnEntryNotFound::THROW_EXCEPTION), std::optional<int64_t>());
			statement->query = query;
			restarts.push_back(std::move(statement));
		}
	}
	multi_statement.statements.insert(multi_statement.statements.begin(), std::make_move_iterator(restarts.begin()),
	                                  std::make_move_iterator(restarts.end()));
}

static std::unique_ptr<ParsedExpression> NextvalOf(const Identifier &sequence) {
	std::vector<std::unique_ptr<ParsedExpression>> arguments;
	arguments.push_back(ConstantExpression::String(Binder::SequenceText(QualifiedName(sequence))));
	return std::make_unique<FunctionExpression>(Identifier("nextval"), std::move(arguments));
}

void StatementPreprocessor::ResolveAddColumn(MultiStatement &multi_statement) const {
	auto &statements = multi_statement.statements;
	if (statements.size() < 2 || statements[0]->type != StatementType::ALTER_STATEMENT) {
		return;
	}
	auto &alter = *statements[0]->Cast<AlterStatement>().info;
	if (alter.type != AlterType::ALTER_TABLE ||
	    alter.Cast<AlterTableInfo>().alter_table_type != AlterTableType::ADD_COLUMN) {
		return;
	}
	auto &add_column = alter.Cast<AddColumnInfo>();
	auto entry = CatalogEntryRetriever(context).GetEntry(
	    AclMode::NoRights, EntryLookupInfo(CatalogType::TABLE_ENTRY, add_column.GetQualifiedName()),
	    OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		if (add_column.if_not_found == OnEntryNotFound::RETURN_NULL) {
			statements.resize(1);
		}
		return;
	}
	if (entry->type != CatalogType::TABLE_ENTRY) {
		return;
	}
	auto &table = entry->Cast<TableCatalogEntry>();
	auto &column = add_column.new_column.Name();
	if (add_column.if_column_not_exists) {
		if (table.ColumnExists(column)) {
			statements.resize(1);
			return;
		}
		add_column.if_column_not_exists = false;
		statements[0]->query = statements[0]->ToString();
	}
	for (auto &statement : statements) {
		if (statement->type != StatementType::CREATE_STATEMENT) {
			continue;
		}
		auto &info = *statement->Cast<CreateStatement>().info;
		if (info.type != CatalogType::SEQUENCE_ENTRY || !info.Cast<CreateSequenceInfo>().serial) {
			continue;
		}
		auto &sequence = info.Cast<CreateSequenceInfo>();
		auto transaction = table.ParentCatalog().GetCatalogTransaction(context);
		auto name = Binder::FreeSequenceName(transaction, table.ParentSchema(transaction), table.name, column);
		sequence.SetQualifiedName(table.GetQualifiedName(name));
		sequence.temporary = table.temporary;
		sequence.owned_by = table.GetQualifiedName(table.name).Path();
		sequence.owned_by.push_back(column);
		statement->query = statement->ToString();
		for (auto &step : statements) {
			if (step->type == StatementType::UPDATE_STATEMENT) {
				step->Cast<UpdateStatement>().node->set_info->expressions[0] = NextvalOf(name);
				step->query = absl::StrCat(step->ToString(), ";");
			} else if (step->type == StatementType::ALTER_STATEMENT) {
				auto &step_info = *step->Cast<AlterStatement>().info;
				if (step_info.type == AlterType::ALTER_TABLE &&
				    step_info.Cast<AlterTableInfo>().alter_table_type == AlterTableType::SET_DEFAULT) {
					step_info.Cast<SetDefaultInfo>().expression = NextvalOf(name);
					step->query = step->ToString();
				}
			}
		}
	}
}

void StatementPreprocessor::ExpandCopyDatabase(std::vector<std::unique_ptr<SQLStatement>> &statements) const {
	std::vector<std::unique_ptr<SQLStatement>> expanded;
	std::vector<std::unique_ptr<SQLStatement>> late_constraints;
	for (auto &statement : statements) {
		expanded.push_back(std::move(statement));
		if (expanded.back()->type != StatementType::COPY_DATABASE_STATEMENT) {
			continue;
		}
		auto &copy = expanded.back()->Cast<CopyDatabaseStatement>();
		if (copy.copy_type != CopyDatabaseType::COPY_SCHEMA ||
		    !Check<StatementRule::CopyDatabase>(duckdb::Role(context))) {
			continue;
		}
		auto &source = Catalog::GetCatalog(context, copy.from_database);
		auto &target = Catalog::GetCatalog(context, copy.to_database).GetName();
		auto transaction = source.GetCatalogTransaction(context);
		const DatabaseRenamer to_target(context, source, target);
		auto entries = PhysicalExport::GetNaiveExportOrder(context, source);
		PhysicalExport::OrderEntries(source, transaction, entries);
		catalog_entry_set_t created;
		for (auto &entry : entries) {
			if (entry.get().type == CatalogType::SEQUENCE_ENTRY) {
				auto owner = source.OwnerOf(transaction, entry);
				if (!owner || owner->type != CatalogType::TABLE_ENTRY) {
					continue;
				}
				auto &table = owner->Cast<TableCatalogEntry>();
				auto column = PhysicalExport::OwningColumn(transaction, table, entry);
				if (!column) {
					continue;
				}
				auto ownership = std::make_unique<ChangeOwnershipInfo>(
				    CatalogType::SEQUENCE_ENTRY,
				    AlterEntryData(
				        QualifiedName::FromCatalogSchema(target, entry.get().ParentSchemaPath(), entry.get().name),
				        OnEntryNotFound::THROW_EXCEPTION),
				    Identifier(), Identifier());
				ownership->owner_path = {table.name, column->Name()};
				auto alter = std::make_unique<AlterStatement>();
				alter->info = std::move(ownership);
				alter->query = alter->ToString();
				expanded.push_back(std::move(alter));
				continue;
			}
			if (entry.get().type == CatalogType::TABLE_ENTRY || entry.get().type == CatalogType::TYPE_ENTRY) {
				auto info = entry.get().GetInfo(transaction);
				for (auto &alter_info :
				     PhysicalExport::TakeLateConstraints(transaction, entry, *info, created, target)) {
					if (alter_info->type == AlterType::ALTER_DOMAIN) {
						auto &constraint = *alter_info->Cast<AlterDomainInfo>().constraint;
						if (constraint.type == ConstraintType::CHECK) {
							Binder::QualifyWithDatabase(context, entry.get().ParentSchema(transaction),
							                            *constraint.Cast<CheckConstraint>().expression);
						}
					}
					to_target.Rename(*alter_info);
					auto alter = std::make_unique<AlterStatement>();
					alter->info = std::move(alter_info);
					alter->query = alter->ToString();
					late_constraints.push_back(std::move(alter));
				}
				created.insert(entry);
				continue;
			}
			if (entry.get().type != CatalogType::INDEX_ENTRY) {
				continue;
			}
			auto info = entry.get().GetInfo(transaction);
			auto &index_info = info->Cast<CreateIndexInfo>();
			auto &schema = entry.get().ParentSchema(transaction);
			for (auto &expression : index_info.parsed_expressions) {
				Binder::QualifyWithDatabase(context, schema, *expression);
			}
			if (index_info.where_clause) {
				Binder::QualifyWithDatabase(context, schema, *index_info.where_clause);
			}
			to_target.Rename(*info);
			info->SetQualifiedName(info->GetQualifiedName().WithCatalog(target));
			auto parser = RenderedSQLParser(context);
			parser.ParseQuery(info->ToString());
			for (auto &index : parser.statements) {
				expanded.push_back(std::move(index));
			}
			if (!entry.get().comment.IsNull()) {
				auto comment = std::make_unique<AlterStatement>();
				comment->info = std::make_unique<SetCommentInfo>(CatalogType::INDEX_ENTRY, info->GetQualifiedName(),
				                                                 entry.get().comment, OnEntryNotFound::THROW_EXCEPTION);
				comment->query = comment->ToString();
				expanded.push_back(std::move(comment));
			}
		}
	}
	absl::c_move(late_constraints, std::back_inserter(expanded));
	statements = std::move(expanded);
}

std::vector<std::unique_ptr<SQLStatement>> StatementPreprocessor::ExpandImport(const ImportStatement &import) const {
	auto &fs = FileSystem::GetFileSystem(context);
	std::vector<std::unique_ptr<SQLStatement>> result;
	for (const auto *file : {"schema.sql", "load.sql"}) {
		auto handle = fs.OpenFile(fs.JoinPath(import.directory, file), FileFlags::FILE_FLAGS_READ);
		const auto size = fs.GetFileSize(*handle);
		std::string text(NumericCast<size_t>(size), '\0');
		fs.Read(*handle, text.data(), size);
		auto parser = RenderedSQLParser(context);
		parser.ParseQuery(text);
		const bool loads = std::string_view(file) == "load.sql";
		for (auto &statement : parser.statements) {
			if (loads && statement->type == StatementType::COPY_STATEMENT) {
				auto &info = *statement->Cast<CopyStatement>().info;
				info.file_path = fs.JoinPath(import.directory, fs.ExtractName(info.file_path));
				statement->query = statement->ToString();
			}
			result.push_back(std::move(statement));
		}
	}
	return result;
}

std::vector<std::unique_ptr<SQLStatement>> StatementPreprocessor::TryReparsePragma(std::unique_ptr<SQLStatement> statement) const {
	// Try reparsing
	const auto info = statement->Cast<PragmaStatement>().info->Copy();
	QueryErrorContext error_context(statement->stmt_location);
	const auto binder = Binder::CreateBinder(context);
	const auto bound_info = binder->BindPragma(*info, error_context);
	if (bound_info->function.query) {
		// Needs reparsing
		FunctionParameters parameters {bound_info->parameters, bound_info->named_parameters};
		const auto query_to_reparse = bound_info->function.query(context, parameters);
		auto parser = RenderedSQLParser(context);
		parser.ParseQuery(query_to_reparse);
		return std::move(parser.statements);
	}
	std::vector<std::unique_ptr<SQLStatement>> res;
	res.push_back(std::move(statement));
	return res;
}

void StatementPreprocessor::Preprocess(ClientContextLock &lock, std::vector<std::unique_ptr<SQLStatement>> &statements,
                                       CurrentTransactionState transaction_context_state, bool wrap_multi) {
	// Quick check: do we need preprocessing at all?
	bool needs_preprocessing = false;
	for (auto &stmt : statements) {
		if (stmt->type == StatementType::PRAGMA_STATEMENT || stmt->type == StatementType::MULTI_STATEMENT ||
		    stmt->type == StatementType::COPY_DATABASE_STATEMENT || stmt->type == StatementType::IMPORT_STATEMENT) {
			needs_preprocessing = true;
			break;
		}
	}
	if (!needs_preprocessing) {
		return;
	}

	context.RunFunctionInTransactionInternal(
	    lock, [&] { PreprocessInternal(lock, statements, transaction_context_state, wrap_multi); });
}

void StatementPreprocessor::PreprocessInternal(ClientContextLock &lock, std::vector<std::unique_ptr<SQLStatement>> &statements,
                                               const CurrentTransactionState transaction_context_state,
                                               bool wrap_multi) {
	CurrentTransactionState chained_transaction_state = NOT_IN_ACTIVE_TRANSACTION;
	std::vector<std::unique_ptr<SQLStatement>> new_statements;
	for (idx_t i = 0; i < statements.size(); i++) {
		auto query = statements[i]->query;
		const CurrentTransactionState full_transaction_state =
		    (transaction_context_state == IN_ACTIVE_TRANSACTION || chained_transaction_state == IN_ACTIVE_TRANSACTION)
		        ? IN_ACTIVE_TRANSACTION
		        : NOT_IN_ACTIVE_TRANSACTION;

		switch (statements[i]->type) {
		case StatementType::PRAGMA_STATEMENT: {
			auto reparsed_statements = TryReparsePragma(std::move(statements[i]));
			const auto handling = GetTransactionHandling(reparsed_statements, full_transaction_state);
			AddStatements(reparsed_statements, handling, new_statements);
			break;
		}
		case StatementType::COPY_DATABASE_STATEMENT: {
			std::vector<std::unique_ptr<SQLStatement>> expanded;
			auto &copy = statements[i]->Cast<CopyDatabaseStatement>();
			if (copy.copy_type == CopyDatabaseType::COPY_SCHEMA_AND_DATA) {
				for (auto copy_type : {CopyDatabaseType::COPY_SCHEMA, CopyDatabaseType::COPY_DATA}) {
					auto part = std::make_unique<CopyDatabaseStatement>(copy.from_database, copy.to_database, copy_type);
					part->query = part->ToString();
					expanded.push_back(std::move(part));
				}
			} else {
				expanded.push_back(std::move(statements[i]));
			}
			ExpandCopyDatabase(expanded);
			const auto handling = GetTransactionHandling(expanded, full_transaction_state, !wrap_multi);
			AddStatements(expanded, handling, new_statements);
			break;
		}
		case StatementType::IMPORT_STATEMENT: {
			auto expanded = ExpandImport(statements[i]->Cast<ImportStatement>());
			const auto handling = GetTransactionHandling(expanded, full_transaction_state);
			AddStatements(expanded, handling, new_statements);
			break;
		}
		case StatementType::MULTI_STATEMENT: {
			auto &multi_statement = statements[i]->Cast<MultiStatement>();
			ExpandTruncate(multi_statement);
			ResolveAddColumn(multi_statement);
			UnpackMultiStatement(multi_statement, full_transaction_state, new_statements, wrap_multi);
			break;
		}
		case StatementType::TRANSACTION_STATEMENT: {
			auto &transaction_stmt = statements[i]->Cast<TransactionStatement>();

			if (transaction_stmt.info->type == TransactionType::BEGIN_TRANSACTION) {
				new_statements.push_back(std::move(statements[i]));
				chained_transaction_state = IN_ACTIVE_TRANSACTION;
				break;
			}
			if (transaction_stmt.info->type == TransactionType::COMMIT ||
			    transaction_stmt.info->type == TransactionType::ROLLBACK) {
				chained_transaction_state = NOT_IN_ACTIVE_TRANSACTION;
			}
			new_statements.push_back(std::move(statements[i]));
			break;
		}
		default: {
			new_statements.push_back(std::move(statements[i]));
		}
		}
	}

	statements = std::move(new_statements);
}
} // namespace duckdb
