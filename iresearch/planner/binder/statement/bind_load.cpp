#include "iresearch/parser/statement/load_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_load.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/extension_helper.hpp"
#include "iresearch/main/extension_install_info.hpp"
#include "iresearch/main/extension_repository_manager.hpp"
#include <algorithm>

namespace duckdb {

BoundStatement Binder::Bind(LoadStatement &stmt) {
	Check<StatementRule::Load>(CheckAs()).Require();
	auto load_type = stmt.info->load_type;
	const bool is_repository = load_type == LoadType::CREATE_REPOSITORY || load_type == LoadType::DROP_REPOSITORY;
	if (is_repository && !DBConfig::GetConfig(context).options.manage_extensions) {
		throw NotImplementedException(
		    "%s EXTENSION REPOSITORY is not supported by SereneDB: extensions are compiled into the server binary and "
		    "cannot be installed at runtime.\nIf you are missing an extension, tell us in "
		    "https://github.com/serenedb/serenedb/issues/887.",
		    load_type == LoadType::CREATE_REPOSITORY ? "CREATE" : "DROP");
	}
	if (!is_repository) {
		const bool is_install = load_type == LoadType::INSTALL || load_type == LoadType::FORCE_INSTALL;
		const auto extension_name = ExtensionHelper::GetExtensionName(stmt.info->filename);

		// SereneDB compiles its extension set into the server binary. Asking for one
		// of those is accepted -- there is nothing to fetch, and LOAD still registers
		// it with this database -- so scripts carrying the usual DuckDB
		// `INSTALL x; LOAD x;` preamble work unchanged. Anything outside that set
		// genuinely cannot be provided at runtime.
		if (!ExtensionHelper::IsLinkedExtension(extension_name)) {
			ExtensionHelper::ThrowExtensionRuntimeUnsupported(extension_name, is_install);
		}
	}

	BoundStatement result;
	result.types = LoadInfo::GetResultTypes(load_type);
	result.names = LoadInfo::GetResultNames(load_type);

	// Ensure the repository exists if it's an alias
	if (!stmt.info->repository.empty() && stmt.info->repo_is_alias) {
		auto &db = DatabaseInstance::GetDatabase(context);
		auto &fs = FileSystem::GetLocal(db);
		ExtensionRepository repository;
		auto repository_url = ExtensionRepository::TryGetRepositoryUrl(stmt.info->repository);
		if (repository_url.empty() &&
		    !ExtensionRepositoryManager::TryGetRepository(db, fs, stmt.info->repository, repository)) {
			throw BinderException("'%s' is not a known repository name. Are you trying to query from a repository by "
			                      "path? Use single quotes: `FROM '%s'`",
			                      stmt.info->repository, stmt.info->repository);
		}
	}

	result.plan = make_uniq<LogicalLoad>(std::move(stmt.info));

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type =
	    load_type == LoadType::CREATE_REPOSITORY ? StatementReturnType::QUERY_RESULT : StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
