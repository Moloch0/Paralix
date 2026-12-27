# Direct CMake builds also work without a Python interpreter.
if(PARALIX_VERSION)
    return()
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/PKG-INFO")
    file(STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/PKG-INFO" metadata REGEX "^Version: " LIMIT_COUNT 1)
    if(metadata MATCHES "^Version: ([0-9]+\\.[0-9]+\\.[0-9]+(\\.[0-9]+)?)")
        set(PARALIX_VERSION "${CMAKE_MATCH_1}")
    endif()
elseif(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/.git")
    find_package(Git QUIET)
    if(Git_FOUND)
        execute_process(COMMAND "${GIT_EXECUTABLE}" describe --tags --exact-match --match "v[0-9]*"
            WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}"
            OUTPUT_VARIABLE tag OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
        if(tag MATCHES "^v([0-9][0-9][0-9][0-9]\\.[0-9]+\\.[0-9]+(\\.[0-9]+)?)$")
            set(PARALIX_VERSION "${CMAKE_MATCH_1}")
        endif()
    endif()
endif()

if(NOT PARALIX_VERSION)
    string(TIMESTAMP PARALIX_VERSION "%Y.%m.%d" UTC)
    string(REPLACE ".0" "." PARALIX_VERSION "${PARALIX_VERSION}")
endif()
