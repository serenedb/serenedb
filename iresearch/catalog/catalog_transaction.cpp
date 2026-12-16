#include "iresearch/catalog/catalog_transaction.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/transaction/transaction.hpp"

namespace duckdb {

CatalogTransaction::CatalogTransaction(Catalog &catalog, ClientContext &context)
    : db(&DatabaseInstance::GetDatabase(context)), context(&context), transaction(&Transaction::Get(context, catalog)),
      view(transaction->GetSnapshotView()) {
}

CatalogTransaction::CatalogTransaction(DatabaseInstance &db, transaction_t transaction_id_p,
                                       VisibilityBound visibility_bound_p)
    : db(&db), context(nullptr), transaction(nullptr), view(transaction_id_p, visibility_bound_p) {
}

ClientContext &CatalogTransaction::GetContext() {
	if (!context) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Attempting to get a context in a CatalogTransaction without a context"));
	}
	return *context;
}

CatalogTransaction CatalogTransaction::GetSystemCatalogTransaction(ClientContext &context) {
	return CatalogTransaction(Catalog::GetSystemCatalog(context), context);
}

CatalogTransaction CatalogTransaction::GetSystemTransaction(DatabaseInstance &db) {
	return CatalogTransaction(db, SYSTEM_TRANSACTION_TIMESTAMP, VisibilityBound::Through(SYSTEM_TRANSACTION_TIMESTAMP));
}

CatalogTransaction CatalogTransaction::GetLatestCommittedTransaction(DatabaseInstance &db) {
	return CatalogTransaction(db, MAX_TRANSACTION_ID, VisibilityBound::AllCommitted());
}

} // namespace duckdb
