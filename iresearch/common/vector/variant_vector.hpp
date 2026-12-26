////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/types/vector.hpp"

namespace duckdb {

struct VariantVector {
	//! Gets a reference to the 'keys' list (dictionary) of a Variant
	DUCKDB_API static Vector &GetKeys(Vector &vec);
	DUCKDB_API static const Vector &GetKeys(const Vector &vec);
	//! Gets a reference to the 'children' list of a Variant
	DUCKDB_API static Vector &GetChildren(Vector &vec);
	DUCKDB_API static const Vector &GetChildren(const Vector &vec);
	//! Gets a reference to the 'keys_index' inside the 'children' list of a Variant
	DUCKDB_API static Vector &GetChildrenKeysIndex(Vector &vec);
	//! Gets a reference to the 'values_index' inside the 'children' list of a Variant
	DUCKDB_API static Vector &GetChildrenValuesIndex(Vector &vec);
	//! Gets a reference to the 'values' list of a Variant
	DUCKDB_API static Vector &GetValues(Vector &vec);
	DUCKDB_API static const Vector &GetValues(const Vector &vec);
	//! Gets a reference to the 'type_id' inside the 'values' list of a Variant
	DUCKDB_API static Vector &GetValuesTypeId(Vector &vec);
	DUCKDB_API static const Vector &GetValuesTypeId(const Vector &vec);
	//! Gets a reference to the 'byte_offset' inside the 'values' list of a Variant
	DUCKDB_API static Vector &GetValuesByteOffset(Vector &vec);
	DUCKDB_API static const Vector &GetValuesByteOffset(const Vector &vec);
	//! Gets a reference to the binary blob 'value', which encodes the data of the row
	DUCKDB_API static Vector &GetData(Vector &vec);
	DUCKDB_API static const Vector &GetData(const Vector &vec);
};

} // namespace duckdb
