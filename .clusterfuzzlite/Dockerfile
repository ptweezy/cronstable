# Builds the fuzz targets in fuzz/ for ClusterFuzzLite; see fuzz/README.md.
# The repository root is the build context, so .dockerignore applies.
FROM gcr.io/oss-fuzz-base/base-builder-python:v1@sha256:febf673cdf02b4bce82d4fcc62e3fefcb3a8699e120f89ed65337a7c47782daa
COPY . $SRC/cronstable
WORKDIR $SRC/cronstable
COPY .clusterfuzzlite/build.sh $SRC/
