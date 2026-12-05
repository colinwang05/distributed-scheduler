# One image holds all three apps; compose.yaml picks which one each container runs.
#
#   docker build -t ds .                 # runtime image
#   docker build --target test .         # also runs the test suite on Linux

FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
      cmake g++ make pkg-config \
      libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc \
      libgtest-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt ./
COPY include include
COPY src src
COPY apps apps
COPY proto proto
COPY tests tests
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build -j"$(nproc)"

FROM build AS test
RUN ctest --test-dir build --output-on-failure

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
      libgrpc++1.51t64 libprotobuf32t64 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/build/ds_scheduler /src/build/ds_worker /src/build/ds_client /usr/local/bin/
