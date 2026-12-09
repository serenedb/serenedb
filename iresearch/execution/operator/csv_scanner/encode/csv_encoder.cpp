#include "iresearch/execution/operator/csv_scanner/encode/csv_encoder.hpp"
#include "iresearch/catalog/catalog.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/function/encoding_function.hpp"
#include "iresearch/main/extension_helper.hpp"

namespace duckdb {

void CSVEncoderBuffer::Initialize(idx_t encoded_size) {
	encoded_buffer_size = encoded_size;
	encoded_buffer = duckdb::unique_ptr<char[]>(new char[encoded_size]);
}

char *CSVEncoderBuffer::Ptr() const {
	return encoded_buffer.get();
}

idx_t CSVEncoderBuffer::GetCapacity() const {
	return encoded_buffer_size;
}

idx_t CSVEncoderBuffer::GetSize() const {
	return actual_encoded_buffer_size;
}

void CSVEncoderBuffer::SetSize(const idx_t buffer_size) {
	D_ASSERT(buffer_size <= encoded_buffer_size);
	actual_encoded_buffer_size = buffer_size;
}

bool CSVEncoderBuffer::HasDataToRead() const {
	return cur_pos < actual_encoded_buffer_size;
}

void CSVEncoderBuffer::Reset() {
	cur_pos = 0;
	actual_encoded_buffer_size = 0;
}

CSVEncoder::CSVEncoder(ClientContext &context_p, const string &encoding_name_to_find, idx_t buffer_size)
    : context(context_p) {
	auto &config = DBConfig::GetConfig(context_p);
	encoding_name = encoding_name_to_find;
	auto function = config.GetEncodeFunction(encoding_name);
	if (!function) {
		// Maybe we can try to auto-load from our encodings extension, if this somehow fails, we just error.
		if (Catalog::TryAutoLoad(context_p, "encodings")) {
			// If it successfully loaded, we can try to get our function again
			function = config.GetEncodeFunction(encoding_name);
		}
	}
	if (!function) {
		// If at this point we still do not have a function we throw an error.
		auto loaded_encodings = config.GetLoadedEncodedFunctions();
		std::ostringstream error;
		error << "The CSV Reader does not support the encoding: \"" << encoding_name_to_find << "\"\n";
		if (!context_p.db->ExtensionIsLoaded("encodings")) {
			error << "It is possible that the encoding exists in the encodings extension. You can try \"INSTALL "
			         "encodings; LOAD encodings\""
			      << "\n";
		}
		error << "The currently supported encodings are: " << '\n';
		for (auto &encoding_function : loaded_encodings) {
			error << "*  " << encoding_function.get().GetName() << '\n';
		}
		throw InvalidInputException(error.str());
	}

	const idx_t lookup_bytes = function->GetLookupBytes();
	encoded_buffer.Initialize(MaxValue<idx_t>(buffer_size - buffer_size % 2, lookup_bytes + lookup_bytes % 2));
	remaining_bytes_buffer.Initialize(function->GetBytesPerIteration());
	encoding_function = function;
}

void CSVEncoder::Reset() {
	encoded_buffer.Reset();
	encoded_buffer.last_buffer = false;
	remaining_bytes_buffer.Reset();
}

idx_t CSVEncoder::Encode(FileHandle &file_handle_input, char *output_buffer, const idx_t decoded_buffer_size) {
	idx_t output_buffer_pos = 0;
	// Check if we have some left-overs. These can either be
	// 1. missing decoded bytes
	if (remaining_bytes_buffer.HasDataToRead()) {
		D_ASSERT(remaining_bytes_buffer.cur_pos == 0);
		memcpy(output_buffer + output_buffer_pos, remaining_bytes_buffer.Ptr(), remaining_bytes_buffer.GetSize());
		output_buffer_pos += remaining_bytes_buffer.GetSize();
		remaining_bytes_buffer.Reset();
	}
	// 2. remaining encoded buffer
	if (encoded_buffer.HasDataToRead()) {
		encoding_function->GetFunction()(encoded_buffer, output_buffer, output_buffer_pos, decoded_buffer_size,
		                                 remaining_bytes_buffer.Ptr(),
		                                 remaining_bytes_buffer.actual_encoded_buffer_size, encoding_function.get());
	}
	// 3. a new encoded buffer from the file
	while (output_buffer_pos < decoded_buffer_size) {
		idx_t current_decoded_buffer_start = output_buffer_pos;
		idx_t carried = 0;
		if (encoded_buffer.cur_pos != encoded_buffer.GetSize() &&
		    encoding_function->GetLookupBytes() > encoded_buffer.GetSize() - encoded_buffer.cur_pos) {
			carried = encoded_buffer.GetSize() - encoded_buffer.cur_pos;
			memmove(encoded_buffer.Ptr(), encoded_buffer.Ptr() + encoded_buffer.cur_pos, carried);
		}
		encoded_buffer.Reset();
		auto actual_encoded_bytes = static_cast<idx_t>(
		    file_handle_input.Read(context, encoded_buffer.Ptr() + carried, encoded_buffer.GetCapacity() - carried));
		encoded_buffer.SetSize(actual_encoded_bytes + carried);
		if (actual_encoded_bytes == 0) {
			encoded_buffer.last_buffer = true;
		}
		encoding_function->GetFunction()(encoded_buffer, output_buffer, output_buffer_pos, decoded_buffer_size,
		                                 remaining_bytes_buffer.Ptr(),
		                                 remaining_bytes_buffer.actual_encoded_buffer_size, encoding_function.get());
		if (output_buffer_pos == current_decoded_buffer_start && encoded_buffer.last_buffer) {
			return output_buffer_pos;
		}
	}
	return output_buffer_pos;
}

} // namespace duckdb
