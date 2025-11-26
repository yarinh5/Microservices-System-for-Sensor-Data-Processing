FROM node:20-alpine
WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm ci || npm install
COPY src ./src
COPY public ./public
EXPOSE 8083
CMD ["npm", "start"]


