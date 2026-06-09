# Build stage
FROM golang:1.25-alpine AS builder

WORKDIR /app

# Скачивание зависимостей
COPY go.mod go.sum ./
RUN go mod download

# Копирование исходного кода
COPY . .

# Статическая сборка бинарника
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o history cmd/server/main.go

# Production stage
FROM alpine:latest

RUN apk --no-cache add ca-certificates tzdata

WORKDIR /app/

# Копирование собранного бинарника из builder
COPY --from=builder /app/history .
COPY --from=builder /app/migrations ./migrations

# Дефолтные порты и конфиги
EXPOSE 6001

CMD ["./history"]

