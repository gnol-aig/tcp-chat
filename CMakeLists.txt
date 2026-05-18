cmake_minimum_required(VERSION 3.10)

project(TCPChatServer C)

set(CMAKE_C_STANDARD 11)

add_executable(server
    src/server.c
)

target_compile_options(server PRIVATE
    -Wall
    -Wextra
    -Wpedantic
)

target_link_libraries(server pthread)
