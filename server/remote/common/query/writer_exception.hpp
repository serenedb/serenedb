#pragma once

#include <stdexcept>
#include <string>
#include <utility>

namespace dbconnector {
namespace query {

class QueryWriterException : public std::exception {
protected:
	std::string message;

public:
	QueryWriterException() = default;

	QueryWriterException(std::string message) : message(std::move(message)) {
	}

	virtual const char *what() const noexcept {
		return message.c_str();
	}
};

} // namespace query
} // namespace dbconnector
