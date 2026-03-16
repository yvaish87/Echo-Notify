FROM node:22-alpine

WORKDIR /app

COPY . .
RUN npm install --workspaces

WORKDIR /app/services/websocket-gateway
RUN npm run build

EXPOSE 3001

CMD ["npm", "run", "start"]
