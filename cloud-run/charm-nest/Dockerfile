# The charm-nest Netlify functions on Cloud Run (README.md beside this file). Built from the directory stage.cjs lays out, never from the repository itself.
FROM node:22-bookworm-slim
ENV NODE_ENV=production
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev --no-audit --no-fund && npm cache clean --force
COPY . .
# (the code is read-only to the running process, as /var/task is on Lambda; /tmp stays writable)
USER node
ENV PORT=8080
CMD ["node", "cloud-run/charm-nest/server.cjs"]
