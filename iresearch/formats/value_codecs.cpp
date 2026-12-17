#include "iresearch/formats/value_codecs.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/main/config.hpp"

#include <absl/strings/match.h>

namespace duckdb {

namespace {

class CastDecoder final : public ValueDecoder {
public:
	explicit CastDecoder(ClientContext &context_p) : context(context_p) {
	}

	bool Decode(Vector &text, Vector &out, idx_t offset, idx_t count, ErrorData &error) final {
		std::string message;
		Vector slice(text, offset, offset + count);
		Vector result(out.GetType(), count);
		const bool cast = VectorOperations::TryCast(context, slice, result, count, &message, false, true);
		result.Flatten();
		if (out.GetType().InternalType() == PhysicalType::VARCHAR) {
			const auto values = FlatVector::GetData<string_t>(result);
			const auto &validity = FlatVector::Validity(result);
			auto target = FlatVector::GetDataMutable<string_t>(out);
			for (idx_t row = 0; row < count; row++) {
				if (validity.RowIsValid(row)) {
					target[offset + row] = values[row];
				} else {
					FlatVector::SetNull(out, offset + row, true);
				}
			}
			StringVector::AddHeapReference(out, result);
		} else {
			VectorOperations::Copy(result, out, count, 0, offset);
		}
		if (cast) {
			return true;
		}
		error = ERROR_DATA(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG(message));
		return false;
	}

private:
	ClientContext &context;
};

} // namespace

ValueRendering ValueRenderingFromString(const std::string &name, const std::string &option) {
	if (absl::EqualsIgnoreCase(name, "duckdb")) {
		return ValueRendering::NATIVE;
	}
	if (absl::EqualsIgnoreCase(name, "postgres")) {
		return ValueRendering::POSTGRES;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG(option, " must be 'duckdb' or 'postgres', got '", name, "'"));
}

std::unique_ptr<ValueDecoder> MakeValueDecoder(ClientContext &context, const LogicalType &type, ValueRendering rendering) {
	if (rendering == ValueRendering::NATIVE) {
		return std::make_unique<CastDecoder>(context);
	}
	auto create = DBConfig::GetConfig(context).create_postgres_decoder;
	if (!create) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("The postgres rendering needs PostgreSQL's input functions, which this database does not "
		                        "provide"));
	}
	return create(context, type);
}

} // namespace duckdb
