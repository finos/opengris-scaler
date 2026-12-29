find_package(GTest CONFIG REQUIRED)

find_package(Python3 COMPONENTS Development REQUIRED)

# This find_package brings in Python3::Python and may reset Python3::Module's imported properties,
# so re-patch both targets via the shared helper from cmake/ScalerPythonModule.cmake.
scaler_patch_python_imported_target(Python3::Module)
scaler_patch_python_imported_target(Python3::Python)

# This function compiles, links, and adds a C++ test executable using Google Test.
# It is shared by all test subdirectories.
function(add_test_executable test_name source_file)
    add_executable(${test_name} ${source_file})

    target_include_directories(${test_name} PRIVATE ${CMAKE_BINARY_DIR})

    target_link_libraries(${test_name} PRIVATE
        object_storage_server_objs
        ymq_objs
        scaler_wrapper_uv
        CapnProto::capnp
        CapnProto::kj
        GTest::gtest_main
        Python3::Python
    )

    add_test(NAME ${test_name} COMMAND ${test_name})

    # Copy the DLLs that the test program links next to it, so that it finds them.
    if (WIN32)
        add_custom_command(TARGET ${test_name} POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
                $<TARGET_RUNTIME_DLLS:${test_name}>
                $<TARGET_FILE_DIR:${test_name}>
            COMMAND_EXPAND_LISTS
        )
    endif()
endfunction()

# Add the directory for the C++ tests.
add_subdirectory(cpp)
