FROM node:22-alpine

WORKDIR /app

COPY . .
RUN npm install --workspaces

WORKDIR /app/services/consumer-service
RUN npm run build

EXPOSE 3002

CMD ["npm", "run", "start"]
