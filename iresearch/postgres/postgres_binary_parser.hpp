//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_binary_parser.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/postgres/postgres_conversion.hpp"
#include "iresearch/postgres/postgres_utils.hpp"

namespace duckdb {

class PostgresBinaryParser {
public:
	PostgresBinaryParser(std::vector<LogicalType> types, std::vector<PostgresType> postgres_types,
	                     PostgresTypeConfig type_config);

	void SetBuffer(data_ptr_t buf, idx_t len);
	bool ReadChunk(DataChunk &output, const std::vector<column_t> &column_ids);
	void CheckHeader();

	//! Decode one binary cell (a PGresult cell carries the same wire encoding
	//! as a COPY BINARY field) into out_vec[output_offset].
	void ReadCell(const LogicalType &type, const PostgresType &postgres_type, data_ptr_t buf, idx_t len,
	              Vector &out_vec, idx_t output_offset) {
		buffer_ptr = buf;
		end = buf + len;
		ReadValueBody(type, postgres_type, static_cast<int32_t>(len), out_vec, output_offset);
	}

private:
	bool Ready() {
		return buffer_ptr != nullptr && buffer_ptr < end;
	}

	bool OutOfBuffer() {
		return buffer_ptr >= end;
	}

private:
	data_ptr_t buffer_ptr = nullptr;
	data_ptr_t end = nullptr;

	std::vector<LogicalType> types;
	std::vector<PostgresType> postgres_types;
	PostgresTypeConfig type_config;

private:
	template <class T>
	inline T ReadIntegerUnchecked() {
		T val = Load<T>(buffer_ptr);
		if (sizeof(T) == sizeof(uint8_t)) {
			// no need to flip single byte
		} else if (sizeof(T) == sizeof(uint16_t)) {
			val = ntohs(val);
		} else if (sizeof(T) == sizeof(uint32_t)) {
			val = ntohl(val);
		} else if (sizeof(T) == sizeof(uint64_t)) {
			val = ntohll(val);
		} else {
			D_ASSERT(0);
		}
		buffer_ptr += sizeof(T);
		return val;
	}

	template <class T>
	inline T ReadInteger() {
		if (buffer_ptr + sizeof(T) > end) {
			throw IOException("Postgres binary reader - out of buffer in ReadInteger");
		}
		return ReadIntegerUnchecked<T>();
	}

	inline bool ReadBoolean() {
		auto i = ReadInteger<uint8_t>();
		return i > 0;
	}

	inline float ReadFloat() {
		auto i = ReadInteger<uint32_t>();
		return *reinterpret_cast<float *>(&i);
	}

	inline double ReadDouble() {
		auto i = ReadInteger<uint64_t>();
		return *reinterpret_cast<double *>(&i);
	}

	inline date_t ReadDate() {
		auto jd = ReadInteger<uint32_t>();
		if (jd == POSTGRES_DATE_INF) {
			return date_t::infinity();
		}
		if (jd == POSTGRES_DATE_NINF) {
			return date_t::ninfinity();
		}
		return date_t(jd + POSTGRES_EPOCH_JDATE - DUCKDB_EPOCH_DATE); // magic!
	}

	inline dtime_t ReadTime() {
		return dtime_t(ReadInteger<uint64_t>());
	}

	inline dtime_tz_t ReadTimeTZ() {
		auto usec = ReadInteger<uint64_t>();
		auto tzoffset = ReadInteger<int32_t>();
		return dtime_tz_t(dtime_t(usec), -tzoffset);
	}

	inline timestamp_t ReadTimestamp() {
		auto usec = ReadInteger<uint64_t>();
		if (usec == POSTGRES_INFINITY) {
			return timestamp_t::infinity();
		}
		if (usec == POSTGRES_NINFINITY) {
			return timestamp_t::ninfinity();
		}
		int64_t timestamp_usec;
		if (!TryAddOperator::Operation(static_cast<int64_t>(usec),
		                               static_cast<int64_t>(POSTGRES_EPOCH_TS - DUCKDB_EPOCH_TS), timestamp_usec)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE), ERR_MSG("timestamp out of range"));
		}
		auto timestamp = timestamp_t(timestamp_usec);
		if (!timestamp.IsFinite()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE), ERR_MSG("timestamp out of range"));
		}
		return timestamp;
	}

	inline interval_t ReadInterval() {
		interval_t res;
		res.micros = ReadInteger<uint64_t>();
		res.days = ReadInteger<uint32_t>();
		res.months = ReadInteger<uint32_t>();
		return res;
	}

	inline hugeint_t ReadUUID() {
		hugeint_t res;
		auto upper = ReadInteger<uint64_t>();
		res.upper = upper ^ (int64_t(1) << 63);
		res.lower = ReadInteger<uint64_t>();
		return res;
	}

	const char *ReadString(idx_t string_length) {
		if (buffer_ptr + string_length > end) {
			throw IOException("Postgres binary reader - out of buffer in ReadString");
		}
		auto result = const_char_ptr_cast(buffer_ptr);
		buffer_ptr += string_length;
		return result;
	}

	PostgresDecimalConfig ReadDecimalConfig();

	static PostgresDecimalKind NonFiniteDecimalKindFromSign(uint16_t dec_sign);

	static std::string NonFiniteDecimalKindToString(PostgresDecimalKind kind);

	template <class T, class OP = DecimalConversionInteger>
	PostgresDecimal<T> ReadDecimal() {
		// this is wild
		auto config = ReadDecimalConfig();

		// we do not support non-finite numerics, need to return NULL or throw
		if (config.sign == NUMERIC_NAN || config.sign == NUMERIC_PINF || config.sign == NUMERIC_NINF) {
			PostgresDecimalKind kind = NonFiniteDecimalKindFromSign(config.sign);
			return PostgresDecimal<T>(kind);
		}

		auto scale_POWER = OP::GetPowerOfTen(config.scale);

		if (config.ndigits == 0) {
			return PostgresDecimal<T>(static_cast<T>(0));
		}
		T integral_part = 0, fractional_part = 0;

		if (config.weight >= 0) {
			integral_part = ReadInteger<uint16_t>();
			for (auto i = 1; i <= config.weight; i++) {
				integral_part *= NBASE;
				if (i < config.ndigits) {
					integral_part += ReadInteger<uint16_t>();
				}
			}
			integral_part *= scale_POWER;
		}

		// we need to find out how large the fractional part is in terms of powers
		// of ten this depends on how many times we multiplied with NBASE
		// if that is different from scale, we need to divide the extra part away
		// again
		// similarly, if trailing zeroes have been suppressed, we have not been multiplying t
		// the fractional part with NBASE often enough. If so, add additional powers
		if (config.ndigits > config.weight + 1) {
			auto fractional_power = (config.ndigits - config.weight - 1) * DEC_DIGITS;
			auto fractional_power_correction = fractional_power - config.scale;
			D_ASSERT(fractional_power_correction < 20);
			fractional_part = 0;
			for (int32_t i = MaxValue<int32_t>(0, config.weight + 1); i < config.ndigits; i++) {
				if (i + 1 < config.ndigits) {
					// more digits remain - no need to compensate yet
					fractional_part *= NBASE;
					fractional_part += ReadInteger<uint16_t>();
				} else {
					// last digit, compensate
					T final_base = NBASE;
					T final_digit = ReadInteger<uint16_t>();
					if (fractional_power_correction >= 0) {
						T compensation = OP::GetPowerOfTen(fractional_power_correction);
						final_base /= compensation;
						final_digit /= compensation;
					} else {
						T compensation = OP::GetPowerOfTen(-fractional_power_correction);
						final_base *= compensation;
						final_digit *= compensation;
					}
					fractional_part *= final_base;
					fractional_part += final_digit;
				}
			}
		}

		// finally
		auto base_res = OP::Finalize(config, integral_part + fractional_part);
		auto val = (config.is_negative ? -base_res : base_res);
		return PostgresDecimal<T>(val);
	}

	void ReadGeometry(const LogicalType &type, const PostgresType &postgres_type, Vector &out_vec, idx_t output_offset);

	void ReadArray(const LogicalType &type, const PostgresType &postgres_type, Vector &out_vec, idx_t output_offset,
	               uint32_t current_count, uint32_t dimensions[], uint32_t ndim);

	void ReadValue(const LogicalType &type, const PostgresType &postgres_type, Vector &out_vec, idx_t output_offset);

	bool CheckDecimalKindSetNull(Vector &out_vec, idx_t output_offset, PostgresDecimalKind dec_kind);

	void ReadValueBody(const LogicalType &type, const PostgresType &postgres_type, int32_t value_len, Vector &out_vec,
	                   idx_t output_offset);
};

} // namespace duckdb
