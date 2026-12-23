//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/external_resources_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/synchronization/mutex.h>
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/value.hpp"
#include <vector>

namespace duckdb {
class DatabaseInstance;
class ClientContext;

//! An external resource this instance tracks, registered under a local name (from CREATE/REGISTER EXTERNAL
//! RESOURCE). `name` is the local alias and the only key enforced here: `(type, handle)` identifies the
//! external thing, but the handle is opaque - two different maps may well denote the same resource, and only
//! the provider could say, at the cost of a round-trip that is not always possible. The rest is the binding
//! kept for display + teardown: from the type's status callback on create, from the caller on register.
//! Parallels ExternalResourceType (the recipe) — one provisioned instance of it.
struct ExternalResource {
	//! The local registration name.
	std::string name;
	//! The resource type (provider) that provisioned it — the key into the type registry.
	std::string type;
	//! Opaque create handle: the resource's identity, passed back to status/destroy.
	Value handle;
	//! Endpoint + db type from the ready status result (for display / later ATTACH). May be empty.
	std::string uri;
	std::string attached_db_type;
	//! Deleter binding for teardown: `<deleter_function>(<deleter_payload>)`. deleter_payload is the handle.
	//! Stored fully qualified where possible, see QualifyTableCallback.
	std::string deleter_function;
	Value deleter_payload;
};

//! Resolve a table-producing callback (a table function or table macro) to its fully-qualified
//! `catalog.schema.name` in `context`'s search path, so it stays resolvable from any other connection later:
//! teardown runs the deleter on a separate internal connection, under a search path that need not match the
//! one in effect at registration. Returns empty if the callback cannot be resolved.
std::string QualifyTableCallback(ClientContext &context, const std::string &name);

//! A deleter binding for an external resource: runs `<deleter_function>(<deleter_payload>)` to tear the
//! resource down. Used to reap a resource on a failed CREATE/REGISTER and to run DESTROY.
class ResourceDeleter {
public:
	ResourceDeleter(DatabaseInstance &db, std::string deleter_function, Value deleter_payload, std::string resource_type,
	                std::string resource_name);

	//! The teardown query `SELECT * FROM <deleter_function>(<deleter_payload>)`, with the function name
	//! safely quoted. Empty if there is no deleter. The single source of the teardown SQL.
	std::string DeleteSQL() const;
	//! Run the teardown on a private internal connection; throws on failure, with a retry hint.
	void Delete(optional_ptr<const ClientContext> caller = nullptr);
	//! Best-effort teardown: logs a warning on failure instead of throwing.
	void TryDelete() noexcept;

private:
	DatabaseInstance &db;
	std::string deleter_function;
	Value deleter_payload;
	std::string resource_type;
	std::string resource_name;
};

//! In-memory, instance-scoped manager of external resource instances (shared across connections). The
//! external resources themselves are durable, but this manager is not: it is the instance's local view of
//! what it manages, rebuilt across restarts via REGISTER. A name is claimed by its first registration.
//! Deliberately not transactional: the resource exists out in the world whether or not the transaction that
//! registered it commits, so dropping the record on rollback would strand it with nothing left to reap it.
class ExternalResourcesManager {
public:
	static ExternalResourcesManager &Get(DatabaseInstance &db);
	static ExternalResourcesManager &Get(ClientContext &context);

	//! Register an instance. Throws if the name is already registered.
	void Add(ExternalResource instance);
	//! Remove the instance with the given name. Returns it if present, nullptr otherwise.
	std::unique_ptr<ExternalResource> Remove(const std::string &name);
	//! The registered instance with the given name, or nullptr if none.
	std::unique_ptr<ExternalResource> Lookup(const std::string &name) const;
	//! Snapshot of all registered instances, in registration order.
	std::vector<ExternalResource> List() const;

private:
	mutable absl::Mutex lock;
	std::vector<ExternalResource> instances;
};

} // namespace duckdb
