cmake_minimum_required(VERSION 3.26)

set(commit "unknown")
if(EXISTS "${GIT_EXECUTABLE}")
    execute_process(
        COMMAND
            ${CMAKE_COMMAND} -E env GIT_OPTIONAL_LOCKS=0 ${GIT_EXECUTABLE} -C
            ${SOURCE_DIR} rev-parse HEAD
        RESULT_VARIABLE failed
        OUTPUT_VARIABLE head
        OUTPUT_STRIP_TRAILING_WHITESPACE
        ERROR_QUIET
    )
    if(NOT failed)
        set(commit "${head}")
        # A checkout leaves these submodules as they are: no build needs them
        execute_process(
            COMMAND
                ${GIT_EXECUTABLE} config --file ${SOURCE_DIR}/.gitmodules
                --get-regexp "\\.update$" "^none$"
            OUTPUT_VARIABLE unused
            ERROR_QUIET
        )
        string(REGEX MATCHALL "[^\n]+" unused "${unused}")
        list(
            TRANSFORM unused
            REPLACE "^submodule\\.(.*)\\.update none$" ":(exclude)\\1"
        )
        execute_process(
            COMMAND
                ${CMAKE_COMMAND} -E env GIT_OPTIONAL_LOCKS=0 ${GIT_EXECUTABLE}
                -C ${SOURCE_DIR} diff --quiet --ignore-submodules=dirty HEAD --
                ${unused}
            RESULT_VARIABLE dirty
            OUTPUT_QUIET
            ERROR_QUIET
        )
        if(NOT dirty EQUAL 0)
            string(APPEND commit "-dirty")
        endif()
    endif()
endif()
file(
    CONFIGURE
    OUTPUT ${OUTPUT}
    CONTENT "#define SERENEDB_COMMIT \"@commit@\"\n"
    @ONLY
)
