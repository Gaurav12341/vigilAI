# syntax=docker/dockerfile:1
# Build context: repository root.  docker build -f demo/shopflow/Dockerfile .
FROM mcr.microsoft.com/dotnet/sdk:10.0.404-noble AS build
WORKDIR /src
COPY global.json Directory.Build.props Directory.Packages.props .editorconfig ./
COPY libs/dotnet/ libs/dotnet/
COPY demo/shopflow/src/ demo/shopflow/src/
# Publish for the target arch only (drops librdkafka natives for other platforms).
ARG TARGETARCH
RUN RID="linux-$([ "$TARGETARCH" = "arm64" ] && echo arm64 || echo x64)" \
 && dotnet restore demo/shopflow/src/Shopflow/Shopflow.csproj -r "$RID" \
 && dotnet publish demo/shopflow/src/Shopflow/Shopflow.csproj -c Release -r "$RID" --self-contained false \
      -o /app --no-restore /p:UseAppHost=false

# Chiseled: no shell, no package manager, non-root (uid 1654) by default.
FROM mcr.microsoft.com/dotnet/aspnet:10.0.15-noble-chiseled
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "Shopflow.dll"]
