FROM node:20-slim

WORKDIR /app

COPY services/realtime-broker/package.json /app/package.json
RUN npm install --omit=dev

COPY services/realtime-broker/server.js /app/server.js

ENV PORT=8091

CMD ["node", "/app/server.js"]
