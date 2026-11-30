# StoreBridge cloud service: reads Kafka, stores in PostgreSQL. `migrate` applies the schema (ADR 013).
# Build from the REPOSITORY ROOT, as the edge agent's (src/EdgeAgent/Dockerfile explains each step):
#   docker build -f src/CloudService/Dockerfile -t storebridge-cloud:dev .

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
USER $APP_UID
ENTRYPOINT ["dotnet", "CloudService.dll"]
