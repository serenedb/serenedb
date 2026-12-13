#pragma once

#include <stdexcept>
#include <string>
#include <utility>

namespace dbconnector {
namespace pool {

class PoolException : public std::exception {
protected:
	std::string message;

public:
	PoolException() = default;

	PoolException(std::string message) : message(std::move(message)) {
	}

	virtual const char *what() const noexcept {
		return message.c_str();
	}
};

} // namespace pool
} // namespace dbconnector
