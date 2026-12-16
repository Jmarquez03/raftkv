# raftkv node image: docker build -t raftkv:latest .
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /app/raftkv .

FROM alpine:3
WORKDIR /app
COPY --from=build /app/raftkv /app/raftkv
# state files go in /app/data (next to the binary); mount a volume there so they survive restarts
ENTRYPOINT ["/app/raftkv"]
