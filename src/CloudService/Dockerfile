# StoreBridge cloud service: reads Kafka, stores in PostgreSQL. `migrate` applies the schema (ADR 013);
# `serve` is the store dashboard (ADR 016), whose page is built here too.
# Build from the REPOSITORY ROOT, as the edge agent's (src/EdgeAgent/Dockerfile explains each step):
#   docker build -f src/CloudService/Dockerfile -t storebridge-cloud:dev .

# The page (src/dashboard-web), built from its lock file with no package's install scripts run
# (.npmrc), so an image never carries a page built on someone's machine. The build fails on a source map.
FROM node:26.13.1-trixie-slim@sha256:abe7e5a82b61a8ef67b315b85497c9e65173387ccf2f4a029248184b8e020be5 AS page
WORKDIR /source/src/dashboard-web
COPY src/dashboard-web/package.json src/dashboard-web/package-lock.json src/dashboard-web/.npmrc ./
RUN npm ci --no-fund --no-audit
COPY src/dashboard-web/ ./
RUN npm run build

FROM mcr.microsoft.com/dotnet/sdk:10.0.404-noble AS build
WORKDIR /source
COPY global.json Directory.Build.props ./
COPY src/CloudService/CloudService.csproj src/CloudService/
RUN dotnet restore src/CloudService/CloudService.csproj --use-current-runtime
COPY src/CloudService/ src/CloudService/
RUN dotnet publish src/CloudService/CloudService.csproj \
      --no-restore \
      --use-current-runtime \
      --self-contained false \
      --configuration Release \
      --output /app/publish

# ASP.NET Core's runtime, not the plain one: the service is a web project, for its API and SignalR (item 6).
FROM mcr.microsoft.com/dotnet/aspnet:10.0.15-noble AS final
WORKDIR /app
COPY --from=build /app/publish .
COPY --from=page /source/src/CloudService/wwwroot ./wwwroot
# The dashboard's cookie keys live here, on a volume. Created now, owned by the app user: a fresh
# named volume copies this folder's owner, so the non-root service can write its keys.
RUN mkdir -p /var/lib/storebridge-dashboard && chown "$APP_UID" /var/lib/storebridge-dashboard
USER $APP_UID
ENTRYPOINT ["dotnet", "CloudService.dll"]
