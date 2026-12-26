# Build stage
FROM golang:1.21-alpine AS builder

WORKDIR /app

# Copy go mod and sum files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o rl-probe cmd/rl-probe/main.go

# Final stage
FROM alpine:latest

# Add ca-certificates for secure connections if needed
RUN apk --no-cache add ca-certificates tzdata

WORKDIR /root/

# Copy the pre-built binary file from the previous stage
COPY --from=builder /app/rl-probe .

# Expose port (can be overridden by config)
EXPOSE 8080

# Command to run the executable
ENTRYPOINT ["./rl-probe"]
CMD ["--help"]
