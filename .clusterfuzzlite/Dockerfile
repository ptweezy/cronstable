# Builds the fuzz targets in fuzz/ for ClusterFuzzLite; see fuzz/README.md.
# The repository root is the build context, so .dockerignore applies.
FROM gcr.io/oss-fuzz-base/base-builder-python:v1@sha256:cf91ac02d2834df5c3d83f6bd90df052603a8bdbb3520702851eecad26d0c7b5
COPY . $SRC/cronstable
WORKDIR $SRC/cronstable
COPY .clusterfuzzlite/build.sh $SRC/
