FROM gcr.io/oss-fuzz-base/base-builder
RUN apt-get update && apt-get install -y --no-install-recommends cmake ninja-build
COPY . $SRC/sluice
WORKDIR $SRC/sluice
COPY .clusterfuzzlite/build.sh $SRC/
