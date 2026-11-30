# Una sola imagen para head, workers, gateway y API HTTP.
# Todos los nodos deben usar EXACTAMENTE la misma version de Python y de Ray.

# Etapa 1: compila el front (web/dist, ~200 KB). Esta etapa tambien es la fuente de Node
# para la imagen final (ver mas abajo).
FROM node:22-slim AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

FROM python:3.12-slim

# Los comandos de los pipelines se ejecutan en los WORKERS, asi que lo que usen (compilar C,
# correr Node...) tiene que estar instalado EN ESTA IMAGEN: no heredan nada de tu maquina.
#  - gcc + make: casos 05, 06 y 11 de tests/fixtures (el paquete gcc aporta tambien `cc`).
#  - node + npm: casos 07, 08 y 11. Se copian de la etapa `web` (Node 22, sin apt: mas ligero).
# Sin cache de dependencias, instalarlas aqui una vez es mejor que que cada tarea las instale.
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev make \
    && rm -rf /var/lib/apt/lists/*
COPY --from=web /usr/local/bin/node /usr/local/bin/node
COPY --from=web /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ ./src/
COPY --from=web /web/dist ./web/dist
ENV PYTHONPATH=/app/src
ENV PYTHONUNBUFFERED=1
ENV CI_WEB_DIR=/app/web/dist
