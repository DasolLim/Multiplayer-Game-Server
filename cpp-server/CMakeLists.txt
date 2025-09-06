cmake_minimum_required(VERSION 3.16)
project(dmg_cpp_server CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(server
  src/main.cpp
)

add_executable(bot
  src/bot.cpp
)

# pthread for unix/mac
if(APPLE)
  target_link_libraries(server PRIVATE pthread)
  target_link_libraries(bot PRIVATE pthread)
endif()

if(UNIX AND NOT APPLE)
  target_link_libraries(server PRIVATE pthread)
  target_link_libraries(bot PRIVATE pthread)
endif()
