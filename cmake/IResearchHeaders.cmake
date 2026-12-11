file(STRINGS ${DIR}/COMPILE_DEFINITIONS.txt definitions)
file(STRINGS ${DIR}/COMPILE_OPTIONS.txt options)
separate_arguments(base UNIX_COMMAND "${FLAGS}")
list(APPEND options ${base} -std=c++${STANDARD})
file(STRINGS ${DIR}/INCLUDE_DIRECTORIES.txt includes)

set(command)
set(roots)
foreach(include IN LISTS includes)
    get_filename_component(root "${include}" REALPATH)
    list(APPEND roots "${root}")
    list(APPEND command -isystem "${include}")
endforeach()
list(REMOVE_DUPLICATES roots)

set(flags)
foreach(definition IN LISTS definitions)
    list(APPEND command "-D${definition}")
    list(APPEND flags "-D${definition}")
endforeach()
foreach(option IN LISTS options)
    if(
        option
            MATCHES
            "^-(std=|m(little-endian|arch=)|fsized-deallocation$|fstrict-vtable-pointers$|nostdinc\\+\\+$|fvisibility)"
    )
        list(APPEND command "${option}")
        list(APPEND flags "${option}")
    endif()
endforeach()

execute_process(
    COMMAND ${CXX} ${command} -M ${SOURCE}
    OUTPUT_VARIABLE deps
    RESULT_VARIABLE result
    ERROR_VARIABLE errors
)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "${errors}")
endif()

string(REPLACE "\\\n" " " deps "${deps}")
string(REGEX REPLACE "^[^:]*: *" "" deps "${deps}")
string(REGEX REPLACE "[ \t\r\n]+" ";" deps "${deps}")

set(entries)
foreach(file IN LISTS deps)
    if(file STREQUAL "")
        continue()
    endif()
    get_filename_component(file "${file}" REALPATH)
    set(best "")
    foreach(root IN LISTS roots)
        string(LENGTH "${root}/" length)
        string(SUBSTRING "${file}" 0 ${length} prefix)
        string(LENGTH "${best}" best_length)
        if(prefix STREQUAL "${root}/" AND length GREATER best_length)
            set(best "${root}")
        endif()
    endforeach()
    if(best STREQUAL "")
        continue()
    endif()
    string(LENGTH "${best}/" length)
    string(SUBSTRING "${file}" ${length} -1 relative)
    if(best MATCHES "/c\\+\\+/v1$")
        set(relative "c++/v1/${relative}")
    endif()
    list(APPEND entries "${file}|${relative}")
endforeach()
list(REMOVE_DUPLICATES entries)
list(SORT entries)

string(REPLACE ";" "\n" entries "${entries}")
file(WRITE ${DIR}/headers.txt "${entries}\n")
string(REPLACE ";" "\n" flags "${flags}")
file(WRITE ${DIR}/flags.txt "${flags}\n")
