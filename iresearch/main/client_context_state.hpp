//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/client_context_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/prepared_statement_mode.hpp"
#include "iresearch/common/exception/transaction_exception.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/main/valid_checker.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"
#include <mutex>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
class ClientContext;
class ErrorData;
class MetaTransaction;
class PreparedStatementData;
class SQLStatement;
class RegisteredStateManager;

enum class RebindQueryInfo { DO_NOT_REBIND, ATTEMPT_TO_REBIND };

struct BindPreparedStatementCallbackInfo {
	PreparedStatementData &prepared_statement;
	optional_ptr<identifier_map_t<BoundParameterData>> parameters;
};

//! ClientContextState is virtual base class for ClientContext-local (or Query-Local, using QueryEnd callback) state
//! e.g. caches that need to live as long as a ClientContext or Query.
class ClientContextState {
public:
	virtual ~ClientContextState() = default;
	virtual void QueryBegin(ClientContext &context) {
	}
	virtual void QueryEnd() {
	}
	virtual void QueryEnd(ClientContext &context) {
		QueryEnd();
	}
	virtual void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) {
		QueryEnd(context);
	}
	virtual void TransactionBegin(MetaTransaction &transaction, ClientContext &context) {
	}
	virtual void TransactionCommit(MetaTransaction &transaction, ClientContext &context) {
	}
	virtual void TransactionRollback(MetaTransaction &transaction, ClientContext &context) {
	}
	virtual void TransactionRollback(MetaTransaction &transaction, ClientContext &context,
	                                 optional_ptr<ErrorData> error) {
		TransactionRollback(transaction, context);
	}
	virtual bool CanRequestRebind() {
		return false;
	}
	virtual RebindQueryInfo OnPlanningError(ClientContext &context, SQLStatement &statement, ErrorData &error) {
		return RebindQueryInfo::DO_NOT_REBIND;
	}
	virtual RebindQueryInfo OnFinalizePrepare(ClientContext &context, PreparedStatementData &prepared_statement,
	                                          PreparedStatementMode mode) {
		return RebindQueryInfo::DO_NOT_REBIND;
	}
	virtual RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info,
	                                                  RebindQueryInfo current_rebind) {
		return RebindQueryInfo::DO_NOT_REBIND;
	}
	virtual void WriteProfilingInformation(std::string *out) {
	}
	virtual void OnTaskStart(ClientContext &context) {
	}
	virtual void OnTaskStop(ClientContext &context) {
	}

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

class RegisteredStateManager {
public:
	template <class T, typename... ARGS>
	std::shared_ptr<T> GetOrCreate(const std::string &key, ARGS &&... args) {
		absl::MutexLock l(lock);
		auto lookup = registered_state.find(key);
		if (lookup != registered_state.end()) {
			return irs::utils::downCast<T>(lookup->second);
		}
		auto cache = std::make_shared<T>(std::forward<ARGS>(args)...);
		registered_state[key] = cache;
		return cache;
	}

	template <class T>
	std::shared_ptr<T> Get(const std::string &key) {
		absl::ReaderMutexLock l(lock);
		auto lookup = registered_state.find(key);
		if (lookup == registered_state.end()) {
			return nullptr;
		}
		return irs::utils::downCast<T>(lookup->second);
	}

	void Insert(const std::string &key, std::shared_ptr<ClientContextState> state_p) {
		absl::MutexLock l(lock);
		registered_state.insert(std::make_pair(key, std::move(state_p)));
	}

	void Remove(const std::string &key) {
		absl::MutexLock l(lock);
		registered_state.erase(key);
	}

	std::vector<std::shared_ptr<ClientContextState>> States() {
		absl::ReaderMutexLock l(lock);
		std::vector<std::shared_ptr<ClientContextState>> states;
		states.reserve(registered_state.size());
		for (auto &entry : registered_state) {
			states.push_back(entry.second);
		}
		return states;
	}

private:
	absl::Mutex lock;
	irs::containers::NodeHashMap<std::string, std::shared_ptr<ClientContextState>> registered_state;
};

} // namespace duckdb
