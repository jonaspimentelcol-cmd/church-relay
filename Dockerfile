FROM node:18-alpine

WORKDIR /app

COPY package.json ./
RUN npm install --production

COPY icecast-relay.js ./

EXPOSE 3001

CMD ["node", "icecast-relay.js"]
