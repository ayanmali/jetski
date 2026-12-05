#!/bin/bash
echo 'compiling...'

find persistence* -type f -delete
sed -i 's/persistence[0-9]/persistence1/g' config.hpp
g++ tests/rpc.cpp -std=c++20 -O1 -fsanitize=address -fno-omit-frame-pointer -Wno-interference-size -Wrestrict -g -o unit0

sed -i 's/persistence[0-9]/persistence2/g' config.hpp
g++ tests/rpc.cpp -std=c++20 -O1 -fsanitize=address -fno-omit-frame-pointer -Wno-interference-size -Wrestrict -g -o unit1

sed -i 's/persistence[0-9]/persistence3/g' config.hpp
g++ tests/rpc.cpp -std=c++20 -O1 -fsanitize=address -fno-omit-frame-pointer -Wno-interference-size -Wrestrict -g -o unit2
