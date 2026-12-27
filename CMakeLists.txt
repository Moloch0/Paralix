cmake_minimum_required(VERSION 3.20)
if(SKBUILD AND SKBUILD_PROJECT_NAME STREQUAL "paralix")
    set(PARALIX_VERSION "${SKBUILD_PROJECT_VERSION}")
    set(PARALIX_PYTHON ON)
else()
    include(cmake/ParalixVersion.cmake)
    option(PARALIX_PYTHON "Build Python bindings" OFF)
endif()
project(Paralix VERSION "${PARALIX_VERSION}" LANGUAGES CXX)
include(CMakePackageConfigHelpers)
find_package(Threads REQUIRED)

add_library(paralix INTERFACE)
add_library(Paralix::paralix ALIAS paralix)
target_compile_features(paralix INTERFACE cxx_std_20)
target_include_directories(paralix INTERFACE
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>"
    "$<INSTALL_INTERFACE:paralix/include>")
target_link_libraries(paralix INTERFACE Threads::Threads)
if(WIN32)
    target_link_libraries(paralix INTERFACE ws2_32)
endif()

install(TARGETS paralix EXPORT ParalixTargets)
install(DIRECTORY include/ DESTINATION paralix/include)
install(EXPORT ParalixTargets NAMESPACE Paralix:: DESTINATION paralix/cmake)
write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/ParalixConfigVersion.cmake"
    COMPATIBILITY AnyNewerVersion ARCH_INDEPENDENT)
install(FILES cmake/ParalixConfig.cmake "${CMAKE_CURRENT_BINARY_DIR}/ParalixConfigVersion.cmake"
    DESTINATION paralix/cmake)

if(PARALIX_PYTHON)
    find_package(Python 3.12 COMPONENTS Interpreter Development.Module REQUIRED)
    find_package(pybind11 CONFIG REQUIRED)
    pybind11_add_module(_paralix NO_EXTRAS src/module.cpp)
    target_link_libraries(_paralix PRIVATE Paralix::paralix)

    set(PARALIX_OPENMP AUTO CACHE STRING "OpenMP support for the Python extension")
    set_property(CACHE PARALIX_OPENMP PROPERTY STRINGS AUTO ON OFF)
    if(PARALIX_OPENMP STREQUAL "ON")
        find_package(OpenMP REQUIRED COMPONENTS CXX)
    elseif(PARALIX_OPENMP STREQUAL "AUTO")
        find_package(OpenMP QUIET COMPONENTS CXX)
    elseif(NOT PARALIX_OPENMP STREQUAL "OFF")
        message(FATAL_ERROR "PARALIX_OPENMP must be AUTO, ON or OFF")
    endif()
    if(NOT PARALIX_OPENMP STREQUAL "OFF" AND OpenMP_CXX_FOUND)
        target_link_libraries(_paralix PRIVATE OpenMP::OpenMP_CXX)
        message(STATUS "Paralix Python OpenMP: enabled")
    else()
        message(STATUS "Paralix Python OpenMP: disabled")
    endif()

    install(TARGETS _paralix LIBRARY DESTINATION paralix)
    if(SKBUILD_STATE STREQUAL "wheel" AND CMAKE_SYSTEM_NAME STREQUAL "Linux"
       AND NOT CMAKE_INSTALL_RPATH AND NOT CMAKE_INSTALL_RPATH_USE_LINK_PATH)
        # Conda compiler specs can append host paths after CMake's own RPATH.
        install(CODE [[
            file(RPATH_REMOVE FILE "$ENV{DESTDIR}${CMAKE_INSTALL_PREFIX}/paralix/$<TARGET_FILE_NAME:_paralix>")
        ]])
    endif()
    if(NOT SKBUILD)
        # Direct CMake consumers import from the build tree before installation.
        set(package_dir "${CMAKE_CURRENT_BINARY_DIR}/python/paralix")
        set_target_properties(_paralix PROPERTIES LIBRARY_OUTPUT_DIRECTORY "${package_dir}$<0:>")
        file(GLOB_RECURSE package_files CONFIGURE_DEPENDS
            RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}" python/paralix/*.py include/paralix/*.hpp)
        foreach(file IN LISTS package_files)
            configure_file("${file}" "${file}" COPYONLY)
        endforeach()
        configure_file(cmake/ParalixConfig.cmake "${package_dir}/cmake/ParalixConfig.cmake" COPYONLY)
        configure_file("${CMAKE_CURRENT_BINARY_DIR}/ParalixConfigVersion.cmake"
            "${package_dir}/cmake/ParalixConfigVersion.cmake" COPYONLY)
        export(EXPORT ParalixTargets NAMESPACE Paralix:: FILE "${package_dir}/cmake/ParalixTargets.cmake")
        install(DIRECTORY python/paralix/ DESTINATION paralix FILES_MATCHING PATTERN "*.py")
    endif()
endif()
