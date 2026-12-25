#include "iresearch/spatial/modules/wkb/wkb_module.hpp"

#include "iresearch/common/types.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/common/types/geometry.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"

namespace duckdb {
namespace {

struct WKBTypes {

	static LogicalType WKB_BLOB() {
		static const auto type = LogicalType::Builtin(LogicalType::BLOB, irs::pg::kSdbWkbBlob, "WKB_BLOB");
		return type;
	}

	static bool ToWKBCast(Vector &source, Vector &result, idx_t count, CastParameters &) {
		Geometry::ToBinary(source, result);
		return true;
	}

	static bool FromWKBCast(Vector &source, Vector &result, idx_t count, CastParameters &params) {
		try {
			return Geometry::FromBinary(source, result, count, params.strict);
		} catch (...) {
			HandleCastError::AssignError("Failed to cast WKB_BLOB to GEOMETRY", params);
			return false;
		}
	}

	static void Register(BuiltinFunctions &loader) {

		// Register the WKB_BLOB type
		loader.AddType("wkb_blob", WKB_BLOB(), irs::pg::kSdbWkbBlob);

		// Also register casts
		// WKB_BLOB -> GEOMETRY (Implicit)
		loader.AddCastFunction(WKB_BLOB(), LogicalType::GEOMETRY(), FromWKBCast, 1);

		// WKB_BLOB -> BLOB (Implicit)
		loader.AddCastFunction(WKB_BLOB(), LogicalType::BLOB, DefaultCasts::ReinterpretCast, 1);

		// TODO: Remove support for this in the future
		// GEOMETRY -> WKB_BLOB (Explicit)
		loader.AddCastFunction(LogicalType::GEOMETRY(), WKB_BLOB(), ToWKBCast);

		// TODO: Remove support for this in the future
		// BLOB -> WKB_BLOB (Explicit)
		loader.AddCastFunction(LogicalType::BLOB, WKB_BLOB(), DefaultCasts::ReinterpretCast);
	}
};

} // namespace

void RegisterWKBModule(BuiltinFunctions &loader) {
	WKBTypes::Register(loader);
}

} // namespace duckdb
