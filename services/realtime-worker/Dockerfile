FROM node:20

WORKDIR /app

COPY services/realtime-worker/package.json /app/package.json

RUN npm install --production

COPY services/realtime-worker/server.js /app/server.js

ENV PORT=8092
ENV NODE_ENV=production

CMD ["node", "server.js"]