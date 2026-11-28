# StoreBridge edge agent — runs "in the store".
# Build from the REPOSITORY ROOT so Directory.Build.props is inside the build context:
#   docker build -f src/EdgeAgent/Dockerfile -t storebridge-edge-agent:dev .

# ---------------------------------------------------------------------------
# Stage 1 - build. The SDK image carries compilers, NuGet and our source code.
# None of it ships to a store; this stage exists only to produce /app/publish.
# Tags are pinned to exact patches so a rebuild next month produces the same
# image. Note the two version lines differ on purpose: the SDK is versioned
# 10.0.4xx while the runtime it emits is 10.0.15.
# ---------------------------------------------------------------------------
FROM mcr.microsoft.com/dotnet/sdk:10.0.404-noble AS build
WORKDIR /source

# Copy only the files that decide WHICH packages to restore, then restore.
# Docker caches each instruction, and because no .cs file is here yet, editing
# source code does not invalidate this layer - the restore is reused.
# Same trick as COPY requirements.txt before COPY . in a Python image.
COPY global.json Directory.Build.props ./
COPY src/EdgeAgent/EdgeAgent.csproj src/EdgeAgent/
RUN dotnet restore src/EdgeAgent/EdgeAgent.csproj

# Now the source, which changes on every edit.
COPY src/EdgeAgent/ src/EdgeAgent/
RUN dotnet publish src/EdgeAgent/EdgeAgent.csproj \
      --no-restore \
      --configuration Release \
      --output /app/publish

# ---------------------------------------------------------------------------
# Stage 2 - runtime. Only the .NET runtime plus our published output: no
# compiler, no NuGet cache, no source. That means a smaller pull to a store PC
# on a poor connection, and far less to attack if the box is compromised.
# ---------------------------------------------------------------------------
FROM mcr.microsoft.com/dotnet/runtime:10.0.15-noble AS final
WORKDIR /app
COPY --from=build /app/publish .

# The agent's own state (outbox.db: its events, ledgers and sync state) lives here, on a volume.
# Created now, owned by the app user: a fresh named volume copies this
# directory's owner, so the non-root agent can write to it. Created by root
# at build time, it would be root's, and the first write would fail.
RUN mkdir -p /var/lib/storebridge && chown "$APP_UID" /var/lib/storebridge

# Microsoft's base images ship a non-root "app" user and expose its id as
# $APP_UID. Running as it now catches "worked because it was root" bugs here
# rather than at a customer site.
USER $APP_UID

# The app is PID 1, so docker stop's SIGTERM reaches .NET directly and the host
# shuts down gracefully. A shell wrapper here would swallow the signal.
ENTRYPOINT ["dotnet", "EdgeAgent.dll"]
