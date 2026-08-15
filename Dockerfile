FROM node:22-alpine
RUN apk add --no-cache wget
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev
COPY server.js db.js ./
COPY public ./public
RUN mkdir -p /data
ENV NODE_ENV=production
ENV PORT=3000
EXPOSE 3000
VOLUME ["/data"]
CMD ["node", "server.js"]
