FROM node:18-alpine

WORKDIR /app

COPY package.json package-lock.json* ./
RUN npm ci --only=production

COPY src ./src
COPY public ./public

EXPOSE 3003
CMD ["npm", "start"]


