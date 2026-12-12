cmake_minimum_required(VERSION 3.16)
project(neta_udp LANGUAGES C)

add_library(neta_udp SHARED src/main/c/udp_packet_info.c)
set_target_properties(neta_udp PROPERTIES C_STANDARD 11 C_STANDARD_REQUIRED YES C_VISIBILITY_PRESET hidden)
target_compile_options(neta_udp PRIVATE -Wall -Wextra -Werror -Wno-unused-command-line-argument -Wno-sign-compare)
target_include_directories(neta_udp PRIVATE "${NETA_JNI_INCLUDE}" "${NETA_JNI_PLATFORM_INCLUDE}")
