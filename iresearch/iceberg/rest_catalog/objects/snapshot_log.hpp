
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class SnapshotLog {
public:
	SnapshotLog();
	SnapshotLog(const SnapshotLog &) = delete;
	SnapshotLog &operator=(const SnapshotLog &) = delete;
	SnapshotLog(SnapshotLog &&) = default;
	SnapshotLog &operator=(SnapshotLog &&) = default;
	class Object3 {
	public:
		Object3();
		Object3(const Object3 &) = delete;
		Object3 &operator=(const Object3 &) = delete;
		Object3(Object3 &&) = default;
		Object3 &operator=(Object3 &&) = default;

	public:
		// Deserialization
		static Object3 FromJSON(JSONValue obj);
		string TryFromJSON(JSONValue obj);

		// Copy
		Object3 Copy() const;

		// Serialization
		void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
		JSONMutableValue ToJSON(JSONWriter &writer) const;

	public:
		int64_t snapshot_id;
		int64_t timestamp_ms;
	};

public:
	// Deserialization
	static SnapshotLog FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	SnapshotLog Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	vector<Object3> value;
};

} // namespace rest_api_objects
} // namespace duckdb
