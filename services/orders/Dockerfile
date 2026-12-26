FROM node:22-slim
WORKDIR /app
COPY package.json orders.js server.js ./
USER node
EXPOSE 9002
CMD ["node", "server.js"]
