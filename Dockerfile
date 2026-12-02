FROM node:24-bookworm-slim

WORKDIR /app
ENV HOST=0.0.0.0
ENV PORT=8080

COPY package.json ./
COPY src/ ./src/
RUN npm run check

USER node
EXPOSE 8080
CMD ["node", "src/server.js"]
