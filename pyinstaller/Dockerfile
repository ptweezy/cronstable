FROM ubuntu:26.04@sha256:d66b366dac61b575bee2aef07e9c26e8070096fbe84a3d4d3eb0da069b5d76db

RUN apt-get -o Acquire::Retries=5 -o APT::Update::Error-Mode=any update && DEBIAN_FRONTEND=noninteractive \
	apt-get install -y -q \
		curl git ca-certificates build-essential zlib1g-dev \
		libbz2-dev libssl-dev libreadline-dev libffi-dev \
		liblzma-dev libsqlite3-dev tk-dev
# pyenv v2.8.15, fetched by commit. Its python-build must define the CPython
# release installed below.
RUN git init -q /root/.pyenv \
	&& git -C /root/.pyenv fetch -q --depth 1 https://github.com/pyenv/pyenv.git 03ffc48ef3cd33808899773df586f3cc7f74470a \
	&& git -C /root/.pyenv checkout -q FETCH_HEAD

ENV PATH="/root/.pyenv/bin:$PATH"

# The CPython release the CI binary lanes freeze.
RUN CONFIGURE_OPTS=--enable-shared pyenv install 3.15.2
RUN pyenv global 3.15.2

# uv accelerates the installs below (parallel downloads + a shared cache). This
# is an amd64-only local build, so the amd64/arm64 uv image covers it and the
# clean `COPY --from` pattern applies -- unlike the multi-arch release
# Dockerfile, which stays on pip for architecture portability. Pin matches
# SETUP_UV_VERSION in .github/workflows/release.yml.
COPY --from=ghcr.io/astral-sh/uv:0.12.5 /uv /uvx /bin/

RUN /root/.pyenv/versions/3.15.2/bin/python -m venv /cronstable
# Point uv at that venv (VIRTUAL_ENV) and never let it fetch a managed Python --
# the pyenv-built 3.15.2 (--enable-shared, above) is what must be baked in.
ENV PATH=/cronstable/bin:$PATH \
    VIRTUAL_ENV=/cronstable \
    UV_PYTHON_DOWNLOADS=never
COPY pyinstaller/build-requirements.txt /tmp/build-requirements.txt
RUN uv pip install setuptools -r /tmp/build-requirements.txt

COPY . /root/cronstable
WORKDIR /root/cronstable
RUN git status
RUN uv pip install .
# Best-effort, wheel-only: bundle uvloop so this (x86_64 glibc) local build gets
# the faster event loop too, through the installer the CI binary jobs use. It
# takes the floor generated from pyproject.toml and the cap on the speedups
# extra there, and uninstalls a wheel that fails verify_extra.py, which
# launches a subprocess on the loop the way the job launcher does. Without
# uvloop the binary runs on asyncio (cronstable/__main__._new_event_loop).
RUN PIP="uv pip" PIPUNINST="uv pip uninstall" \
	sh pyinstaller/install_extra.sh uvloop "@,<0.24" wheel "using asyncio"
RUN python pyinstaller/cronstable --version
RUN pyinstaller pyinstaller/cronstable.spec
RUN ls -sFh dist/cronstable
RUN dist/cronstable --version
