FROM node:20-alpine
WORKDIR /app
COPY package.json ./
COPY src ./src
COPY tools ./tools
COPY scripts ./scripts
RUN mkdir -p /data && chown -R node:node /app /data
USER node
ENV NODE_ENV=production
ENV DATA_DIR=/data
EXPOSE 3000 3001 3002 3003 3004 3005
CMD ["node", "scripts/start-all.js"]
