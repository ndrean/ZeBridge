# The bridge and the sweeper of a checkout, for three.sh build. `binaries` is what leaves the machine that builds.
FROM debian:13-slim AS build
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends ca-certificates curl xz-utils libpq-dev libzstd-dev >/dev/null \
 && curl -fsSL "https://ziglang.org/download/0.17.1/zig-$(uname -m)-linux-0.17.1.tar.xz" | tar xJ -C /opt && ln -s /opt/zig-*/zig /usr/local/bin/zig
WORKDIR /src
COPY . .
# baseline: the machines may not have the same processor
RUN --mount=type=cache,target=/root/.cache/zig --mount=type=cache,target=/src/.zig-cache \
    zig build bridge sweeper -Doptimize=ReleaseSafe -Dcpu=baseline -p /out
FROM scratch AS binaries
COPY --from=build /out/bin/bridge /out/bin/bridge_sweeper /
