FROM node:22-alpine

WORKDIR /app

COPY . .
RUN npm install --workspaces

WORKDIR /app/services/producer-service
RUN npm run build

EXPOSE 3000

CMD ["npm", "run", "start"]
