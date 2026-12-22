# Development server only. Same Node version as .tool-versions
FROM node:22.17.0-slim
WORKDIR /app
RUN chown node:node .
USER node
COPY --chown=node:node package.json package-lock.json ./
RUN npm ci
COPY --chown=node:node . .
EXPOSE 5173
CMD ["node_modules/.bin/vite", "--host"]
