FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd

RUN apt-get -o Acquire::Retries=5 -o APT::Update::Error-Mode=any update && DEBIAN_FRONTEND=noninteractive \
	apt-get install -y -q \
		curl git ca-certificates build-essential zlib1g-dev \
		libbz2-dev libssl-dev libreadline-dev libffi-dev \
		liblzma-dev libsqlite3-dev tk-dev
# pyenv v2.9.1, fetched by commit. Its python-build must define the CPython
# release installed below.
RUN git init -q /root/.pyenv \
	&& git -C /root/.pyenv fetch -q --depth 1 https://github.com/pyenv/pyenv.git 4b41ec01766864172a2840530c44fbec9e214ac0 \
	&& git -C /root/.pyenv checkout -q FETCH_HEAD

ENV PATH="/root/.pyenv/bin:$PATH"

# The CPython release that the glibc amd64 lane freezes.
RUN CONFIGURE_OPTS=--enable-shared pyenv install 3.15.3
RUN pyenv global 3.15.3

# uv accelerates the installs below (parallel downloads + a shared cache). This
# is an amd64-only local build, so the amd64/arm64 uv image covers it and the
# clean `COPY --from` pattern applies -- unlike the multi-arch release
# Dockerfile, which stays on pip for architecture portability. Pin matches
# SETUP_UV_VERSION in .github/workflows/release.yml.
COPY --from=ghcr.io/astral-sh/uv:0.13.12 /uv /uvx /bin/

RUN /root/.pyenv/versions/3.15.3/bin/python -m venv /cronstable
# Point uv at that venv (VIRTUAL_ENV) and never let it fetch a managed Python --
# the pyenv-built 3.15.3 (--enable-shared, above) is what must be baked in.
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
# the faster event loop too. The installer is the one the CI binary jobs use,
# with the same floor and cap. It uninstalls a wheel that fails verify_extra.py,
# and the binary then runs on asyncio (cronstable/__main__._new_event_loop).
RUN PIP="uv pip" PIPUNINST="uv pip uninstall" \
	sh pyinstaller/install_extra.sh uvloop "@" wheel "using asyncio"
RUN python pyinstaller/cronstable --version
RUN pyinstaller pyinstaller/cronstable.spec
RUN ls -sFh dist/cronstable
RUN dist/cronstable --version
