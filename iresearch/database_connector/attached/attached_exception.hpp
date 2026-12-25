#pragma once

#include <stdexcept>
#include <string>
#include <utility>

namespace dbconnector {
namespace attached {

class AttachedException : public std::exception {
protected:
	std::string message;

public:
	AttachedException() = default;

	AttachedException(std::string message) : message(std::move(message)) {
	}

	virtual const char *what() const noexcept {
		return message.c_str();
	}
};

} // namespace attached
} // namespace dbconnector
