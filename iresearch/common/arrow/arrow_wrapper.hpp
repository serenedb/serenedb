//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/arrow/arrow_wrapper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "iresearch/common/arrow/arrow.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/helper.hpp"

//! Here we have the internal duckdb classes that interact with Arrow's Internal Header (i.e., duckdb/commons/arrow.hpp)
namespace duckdb {

class ArrowSchemaWrapper {
public:
	ArrowSchema arrow_schema;

	ArrowSchemaWrapper() {
		arrow_schema.release = nullptr;
	}
	ArrowSchemaWrapper(ArrowSchemaWrapper &&other) noexcept : arrow_schema(other.arrow_schema) {
		other.arrow_schema.release = nullptr;
	}
	ArrowSchemaWrapper &operator=(ArrowSchemaWrapper &&other) noexcept {
		if (this != &other) {
			if (arrow_schema.release) {
				arrow_schema.release(&arrow_schema);
			}
			arrow_schema = other.arrow_schema;
			other.arrow_schema.release = nullptr;
		}
		return *this;
	}
	ArrowSchema *get() {
		return &arrow_schema;
	}
	const ArrowSchema *get() const {
		return &arrow_schema;
	}
	ArrowSchema *operator->() {
		return &arrow_schema;
	}
	const ArrowSchema *operator->() const {
		return &arrow_schema;
	}
	//! Releases the schema, leaving the wrapper empty
	void reset() {
		if (arrow_schema.release) {
			arrow_schema.release(&arrow_schema);
		}
		arrow_schema.release = nullptr;
	}

	~ArrowSchemaWrapper();
};
class ArrowArrayWrapper {
public:
	ArrowArray arrow_array;
	ArrowArrayWrapper() {
		arrow_array.length = 0;
		arrow_array.release = nullptr;
	}
	ArrowArrayWrapper(ArrowArrayWrapper &&other) noexcept : arrow_array(other.arrow_array) {
		other.arrow_array.release = nullptr;
	}
	//! Hands the array to the caller, who releases it from then on
	void MoveTo(ArrowArray &out) {
		out = arrow_array;
		arrow_array.release = nullptr;
	}
	ArrowArray *get() {
		return &arrow_array;
	}
	const ArrowArray *get() const {
		return &arrow_array;
	}
	ArrowArray *operator->() {
		return &arrow_array;
	}
	const ArrowArray *operator->() const {
		return &arrow_array;
	}
	//! Releases the array, leaving the wrapper empty
	void reset() {
		if (arrow_array.release) {
			arrow_array.release(&arrow_array);
		}
		arrow_array.release = nullptr;
	}
	ArrowArrayWrapper &operator=(ArrowArrayWrapper &&other) noexcept {
		if (this != &other) {
			if (arrow_array.release) {
				arrow_array.release(&arrow_array);
			}
			arrow_array = other.arrow_array;
			other.arrow_array.release = nullptr;
		}
		return *this;
	}
	~ArrowArrayWrapper();
};

struct ArrowStreamError {
	ErrorData error;

	static const char *GetLastError(ArrowArrayStream *stream);
};

class ArrowArrayStreamWrapper {
public:
	ArrowArrayStream arrow_array_stream;

public:
	virtual std::shared_ptr<ArrowArrayWrapper> GetNextChunk();

	const char *GetError();

	virtual ~ArrowArrayStreamWrapper();
	ArrowArrayStreamWrapper() {
		arrow_array_stream.release = nullptr;
	}
};

} // namespace duckdb
